// Package server runs d2k's listeners: the Docker API over mutual TLS (or
// plain TCP when explicitly insecure), an optional unix socket, and a plain
// health endpoint for kubelet probes.
package server

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
	"golang.org/x/net/netutil"

	"github.com/portainer/d2k/internal/streams"
)

// Config selects and configures the listeners.
type Config struct {
	// Insecure serves the Docker API over plain TCP on Port. Otherwise it is
	// served over mutual TLS on TLSPort and the certificate files are required.
	Insecure bool
	Port     int
	TLSPort  int

	CertFile string // server certificate
	KeyFile  string // server key
	CAFile   string // CA that client certificates must chain to

	// CertPEM, KeyPEM and CAPEM, when set, are used instead of the files:
	// the material d2k created itself at startup.
	CertPEM, KeyPEM, CAPEM []byte

	// SocketPath, when set, also serves the Docker API on a unix socket,
	// protected by file permissions rather than TLS.
	SocketPath string

	// HealthPort serves GET /healthz over plain HTTP.
	HealthPort int
}

// Bound HTTP request reads, not response streams or hijacked connections.
const (
	readHeaderTimeout    = 30 * time.Second
	readRequestTimeout   = 60 * time.Second
	maxAPIConnections    = 128
	maxHealthConnections = 16
	maxHeaderBytes       = 128 << 10
)

// Run serves handler on the configured listeners until ctx is cancelled,
// then shuts them down gracefully. It fails before serving anything when the
// TLS material cannot be loaded.
func Run(ctx context.Context, cfg Config, handler http.Handler) error {
	if ctx.Err() != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	handler = streams.WithLifetime(ctx, handler)
	baseContext := func(net.Listener) context.Context { return ctx }
	var servers []*http.Server
	var listeners []net.Listener
	var checkReady func() error
	// Close partial listener setup on error as well as on normal shutdown.
	defer func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
	}()

	api := &http.Server{
		Handler:           handler,
		BaseContext:       baseContext,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readRequestTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
		// A non-nil, empty map disables HTTP/2: Docker's attach and exec
		// endpoints hijack the HTTP/1.1 connection.
		TLSNextProto: map[string]func(*http.Server, *tls.Conn, http.Handler){},
	}
	if cfg.Insecure {
		l, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.Port))
		if err != nil {
			return err
		}
		log.Warn().Str("context", "Server").Any("addr", l.Addr().String()).Msg("D2K_INSECURE is set: serving the Docker API without TLS or authentication")
		servers, listeners = append(servers, api), append(listeners, netutil.LimitListener(l, maxAPIConnections))
	} else {
		var tlsConfig *tls.Config
		var err error
		if cfg.CertPEM != nil {
			tlsConfig, err = staticMutualTLS(cfg.CertPEM, cfg.KeyPEM, cfg.CAPEM)
		} else {
			tlsConfig, checkReady, err = reloadingMutualTLS(cfg.CertFile, cfg.KeyFile, cfg.CAFile)
		}
		if err != nil {
			return fmt.Errorf("mTLS is required (set D2K_INSECURE=true to serve without TLS): %w", err)
		}
		raw, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.TLSPort))
		if err != nil {
			return err
		}
		// Limit raw connections before TLS so net/http still sees *tls.Conn.
		l := tls.NewListener(netutil.LimitListener(raw, maxAPIConnections), tlsConfig)
		log.Info().Str("context", "Server").Any("addr", l.Addr().String()).Msg("Serving the Docker API over mutual TLS")
		servers, listeners = append(servers, api), append(listeners, l)
	}

	if cfg.SocketPath != "" {
		l, err := listenUnix(cfg.SocketPath)
		if err != nil {
			return err
		}
		log.Info().Str("context", "Server").Any("path", cfg.SocketPath).Msg("Serving the Docker API on a unix socket")
		sock := &http.Server{Handler: handler, BaseContext: baseContext, ReadHeaderTimeout: readHeaderTimeout, ReadTimeout: readRequestTimeout, MaxHeaderBytes: maxHeaderBytes}
		servers, listeners = append(servers, sock), append(listeners, netutil.LimitListener(l, maxAPIConnections))
	}

	health := http.NewServeMux()
	health.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	health.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if checkReady != nil && checkReady() != nil {
			http.Error(w, "TLS material unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	l, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.HealthPort))
	if err != nil {
		return err
	}
	servers = append(servers, &http.Server{Handler: health, ReadHeaderTimeout: readHeaderTimeout, ReadTimeout: readRequestTimeout, MaxHeaderBytes: maxHeaderBytes})
	listeners = append(listeners, netutil.LimitListener(l, maxHealthConnections))

	if ctx.Err() != nil {
		return nil
	}
	errs := make(chan error, len(servers))
	for i, srv := range servers {
		go func() {
			if err := srv.Serve(listeners[i]); !errors.Is(err, http.ErrServerClosed) {
				errs <- err
			}
		}()
	}

	select {
	case err := <-errs:
		cancel()
		shutdown(servers)
		return err
	case <-ctx.Done():
		shutdown(servers)
		return nil
	}
}

func shutdown(servers []*http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, srv := range servers {
		if err := srv.Shutdown(ctx); err != nil {
			_ = srv.Close()
		}
	}
}

// listenUnix listens on path, replacing a stale socket from a previous run.
func listenUnix(path string) (net.Listener, error) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	l, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o660); err != nil {
		_ = l.Close()
		return nil, err
	}
	return l, nil
}

// mutualTLS returns a TLS configuration that requires a client certificate
// signed by the CA in caFile. The files are reloaded when they change, so a
// rotated Kubernetes Secret takes effect without a restart.
func mutualTLS(certFile, keyFile, caFile string) (*tls.Config, error) {
	cfg, _, err := reloadingMutualTLS(certFile, keyFile, caFile)
	return cfg, err
}

func reloadingMutualTLS(certFile, keyFile, caFile string) (*tls.Config, func() error, error) {
	r := &reloader{certFile: certFile, keyFile: keyFile, caFile: caFile}
	check := func() error {
		_, _, err := r.current()
		return err
	}
	if err := check(); err != nil {
		return nil, nil, err
	}
	base := &tls.Config{
		MinVersion:             tls.VersionTLS12,
		ClientAuth:             tls.RequireAndVerifyClientCert,
		NextProtos:             []string{"http/1.1"},
		SessionTicketsDisabled: true,
	}
	return &tls.Config{
		MinVersion:             tls.VersionTLS12,
		NextProtos:             []string{"http/1.1"},
		SessionTicketsDisabled: true,
		// Every new handshake uses a complete valid generation, not stale
		// trust cached after a failed read or a corrupt Secret rotation.
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			cert, pool, err := r.current()
			if err != nil {
				return nil, err
			}
			cfg := base.Clone()
			cfg.Certificates = []tls.Certificate{cert}
			cfg.ClientCAs = pool
			return cfg, nil
		},
	}, check, nil
}

// staticMutualTLS is mutualTLS for material held in memory, which does not
// change while d2k runs.
func staticMutualTLS(certPEM, keyPEM, caPEM []byte) (*tls.Config, error) {
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("load server certificate: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("load client CA: no certificates")
	}
	return &tls.Config{
		MinVersion:             tls.VersionTLS12,
		NextProtos:             []string{"http/1.1"},
		ClientAuth:             tls.RequireAndVerifyClientCert,
		Certificates:           []tls.Certificate{cert},
		ClientCAs:              pool,
		SessionTicketsDisabled: true,
	}, nil
}

// reloader tracks content, not modification time. Failed reads never mark
// an invalid generation as accepted. Existing connections are not revoked;
// new handshakes fail closed until all required material is valid.
type reloader struct {
	certFile, keyFile, caFile string

	mu     sync.Mutex
	cert   tls.Certificate
	pool   *x509.CertPool
	digest [3][sha256.Size]byte
}

const maxTLSFileSize = 1 << 20

func readTLSFile(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, maxTLSFileSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxTLSFileSize {
		return nil, fmt.Errorf("TLS file %q exceeds the size limit", path)
	}
	return data, nil
}

// tlsPaths resolves the Kubernetes AtomicWriter generation once. Reading
// three independent symlinks through ..data could otherwise mix versions
// if the projected volume changes during a handshake.
func (r *reloader) tlsPaths() ([3]string, error) {
	paths := [3]string{r.certFile, r.keyFile, r.caFile}
	dir := filepath.Dir(paths[0])
	if filepath.Dir(paths[1]) != dir || filepath.Dir(paths[2]) != dir {
		return paths, nil
	}
	link := filepath.Join(dir, "..data")
	if _, err := os.Lstat(link); errors.Is(err, os.ErrNotExist) {
		return paths, nil
	} else if err != nil {
		return paths, err
	}
	// Only use the shared generation for the ordinary projected-file links.
	for _, path := range paths {
		target, err := os.Readlink(path)
		if err != nil || target != filepath.Join("..data", filepath.Base(path)) {
			return paths, nil
		}
	}
	generation, err := filepath.EvalSymlinks(link)
	if err != nil {
		return paths, err
	}
	for i := range paths {
		paths[i] = filepath.Join(generation, filepath.Base(paths[i]))
	}
	return paths, nil
}

func (r *reloader) current() (tls.Certificate, *x509.CertPool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	paths, err := r.tlsPaths()
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	var data [3][]byte
	var digest [3][sha256.Size]byte
	for i, path := range paths {
		data[i], err = readTLSFile(path)
		if err != nil {
			return tls.Certificate{}, nil, fmt.Errorf("read TLS material: %w", err)
		}
		digest[i] = sha256.Sum256(data[i])
	}
	if r.pool != nil && digest == r.digest {
		return r.cert, r.pool, nil
	}
	cert, err := tls.X509KeyPair(data[0], data[1])
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("load server certificate: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data[2]) {
		return tls.Certificate{}, nil, fmt.Errorf("load client CA: no certificates")
	}
	if r.pool != nil {
		log.Info().Str("context", "Server").Msg("Reloaded TLS material")
	}
	r.cert, r.pool, r.digest = cert, pool, digest
	return r.cert, r.pool, nil
}
