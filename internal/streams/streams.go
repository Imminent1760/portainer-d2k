// Package streams implements the Docker Engine API's stream formats: the
// multiplexed framing of stdout and stderr, and taking over the connection
// for attach and exec.
package streams

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Stream identifiers in a multiplexed stream.
const (
	Stdout byte = 1
	Stderr byte = 2
)

// Multiplexed returns a writer that frames each write for the given stream
// as Docker does: a header of the stream, three zero bytes and the payload
// length (big-endian uint32), then the payload. Each frame is one Write on w,
// so writers for stdout and stderr can share a w that is safe for concurrent
// writes, such as a net.Conn.
func Multiplexed(w io.Writer, stream byte) io.Writer {
	return muxWriter{w: w, stream: stream}
}

type muxWriter struct {
	w      io.Writer
	stream byte
}

func (m muxWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	frame := make([]byte, 8+len(p))
	frame[0] = m.stream
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(p)))
	copy(frame[8:], p)
	if _, err := m.w.Write(frame); err != nil {
		return 0, err
	}
	return len(p), nil
}

type lifetimeKey struct{}

// WithLifetime exposes the daemon lifetime independently of a request's
// cancellation. Docker clients may half-close stdin while expecting output.
func WithLifetime(ctx context.Context, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), lifetimeKey{}, ctx)))
	})
}

// Lifetime returns the daemon lifetime for a streaming or detached operation.
func Lifetime(ctx context.Context) context.Context {
	if lifetime, ok := ctx.Value(lifetimeKey{}).(context.Context); ok {
		return lifetime
	}
	return context.WithoutCancel(ctx)
}

type lifetimeConn struct {
	net.Conn
	stop    func() bool
	writeMu sync.Mutex
}

// Write bounds blocked output, not the duration of an interactive session.
// Serialize writes so concurrent stdout/stderr cannot extend each other's deadline.
func (c *lifetimeConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.Conn.SetWriteDeadline(time.Now().Add(30 * time.Second)); err != nil {
		_ = c.Close()
		return 0, err
	}
	n, err := c.Conn.Write(p)
	if err != nil {
		_ = c.Close()
	}
	return n, err
}

func (c *lifetimeConn) Close() error {
	c.stop()
	return c.Conn.Close()
}

// Hijack takes over the connection of an attach or exec request and writes
// the response head as the daemon does: 101 UPGRADED when the client asked
// to upgrade to "tcp", 200 otherwise; a raw stream for a TTY, a multiplexed
// one otherwise. The returned reader holds what the client sends next,
// including bytes it sent with the request.
func Hijack(w http.ResponseWriter, r *http.Request, tty bool) (net.Conn, *bufio.Reader, error) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("the connection cannot be taken over")
	}
	conn, rw, err := hijacker.Hijack()
	if err != nil {
		return nil, nil, fmt.Errorf("unable to take over the connection: %w", err)
	}

	// HTTP request deadlines must not constrain an interactive connection.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}

	// HTTP Server.Shutdown does not own hijacked connections.
	// Close them even when a stream is blocked on a client read/write.
	raw := conn
	conn = &lifetimeConn{Conn: raw, stop: context.AfterFunc(Lifetime(r.Context()), func() { _ = raw.Close() })}
	contentType := "application/vnd.docker.multiplexed-stream"
	if tty {
		contentType = "application/vnd.docker.raw-stream"
	}
	head := "HTTP/1.1 200 OK\r\nContent-Type: " + contentType + "\r\n\r\n"
	if strings.EqualFold(r.Header.Get("Upgrade"), "tcp") {
		head = "HTTP/1.1 101 UPGRADED\r\nContent-Type: " + contentType + "\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n"
	}
	if _, err := conn.Write([]byte(head)); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, rw.Reader, nil
}
