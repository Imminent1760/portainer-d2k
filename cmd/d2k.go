package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/sethvargo/go-envconfig"

	"github.com/portainer/d2k/internal/adapter"
	"github.com/portainer/d2k/internal/config"
	"github.com/portainer/d2k/internal/logging"
	"github.com/portainer/d2k/internal/pki"
	"github.com/portainer/d2k/internal/router"
	"github.com/portainer/d2k/internal/server"
)

const usage = `usage:
  d2k                              serve the Docker API (configured by D2K_* environment variables)
  d2k pki init --san NAME[,NAME] [--out DIR]
                                   create a CA, a server certificate valid for each NAME (DNS name
                                   or IP address clients use to reach d2k) and a client certificate
  d2k network migrate [--apply --confirm DIGEST]
                                   preview or apply stopped-workload network metadata migration
  d2k service bind --service NAME --deployment NAME [--apply --confirm DIGEST]
                                   preview or bind an explicitly reviewed legacy Service offline
  d2k sleep SECONDS                sleep for SECONDS; the image has no shell or coreutils, so this
                                   is what the preStop hook in deploy/kubernetes.yaml runs`

func main() {
	if len(os.Args) > 1 {
		if len(os.Args) > 2 && os.Args[1] == "pki" && os.Args[2] == "init" {
			pkiInit(os.Args[3:])
			return
		}
		if len(os.Args) > 2 && os.Args[1] == "network" && os.Args[2] == "migrate" {
			networkMigrate(os.Args[3:])
			return
		}
		if len(os.Args) > 2 && os.Args[1] == "service" && os.Args[2] == "bind" {
			serviceBind(os.Args[3:])
			return
		}
		if len(os.Args) > 2 && os.Args[1] == "sleep" {
			sleep(os.Args[2])
			return
		}
		exitUsage()
	}
	serve(false)
}

func sleep(seconds string) {
	n, err := strconv.Atoi(seconds)
	if err != nil || n < 0 {
		fmt.Fprintf(os.Stderr, "sleep: invalid duration %q\n", seconds)
		os.Exit(2)
	}
	time.Sleep(time.Duration(n) * time.Second)
}

func exitUsage() {
	fmt.Fprintln(os.Stderr, usage)
	os.Exit(2)
}

func pkiInit(args []string) {
	fs := flag.NewFlagSet("pki init", flag.ExitOnError)
	sans := fs.String("san", "", "comma-separated DNS names and IP addresses for the server certificate")
	out := fs.String("out", "d2k-pki", "output directory")
	_ = fs.Parse(args)
	if *sans == "" {
		exitUsage()
	}
	if err := pki.Init(*out, strings.Split(*sans, ",")); err != nil {
		fmt.Fprintf(os.Stderr, "unable to create certificates: %s\n", err)
		os.Exit(1)
	}
	fmt.Printf(`Certificates written to %[1]s.

Load the server certificate into Kubernetes:
  kubectl -n <namespace> create secret generic d2k-tls --from-file=%[1]s/server

Point Docker clients at the client certificate:
  export DOCKER_HOST=tcp://<address>:2376 DOCKER_TLS_VERIFY=1 DOCKER_CERT_PATH=%[1]s/client

Keep %[1]s/ca.key private; it can sign certificates d2k trusts.
`, *out)
}

// Only the live test executable can pass allowIsolation=true; the shipped
// command retains its qualification guard.
func serve(allowIsolation bool) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	var cfg config.Config
	if err := envconfig.Process(ctx, &cfg); err != nil {
		log.Fatal().Str("context", "Startup").Err(err).Msg("Unable to parse configuration")
	}
	if err := logging.Configure(cfg.LogLevel, cfg.LogFormat); err != nil {
		log.Fatal().Str("context", "Startup").Err(err).Msg("Unable to configure logging")
	}

	log.Info().Str("context", "Startup").Str("namespace", cfg.Namespace).Bool("swarm_mode", cfg.SwarmMode).Msg("Starting d2k")

	a, err := adapter.NewKubernetesDockerAdapter(&adapter.Options{Config: &cfg})
	if err != nil {
		log.Fatal().Str("context", "Startup").Err(err).Msg("Unable to create Kubernetes adapter")
	}
	log.Info().Str("context", "Startup").Str("namespace", cfg.Namespace).Msg("Connected to Kubernetes namespace")

	if err := a.ValidateNamespaceAdmission(ctx); err != nil {
		log.Fatal().Err(err).Msg("Namespace admission preflight failed; install the d2k admission policy and use its restricted ServiceAccount")
	}

	if err := a.ValidateNetworkIsolationMode(ctx); err != nil {
		log.Fatal().Err(err).Msg("Unable to validate network isolation mode")
	}

	// A development candidate must never advertise enforced network isolation
	// before Swarm integration, ownership fencing and live CNI acceptance are
	// complete. Keep the flat-mode default usable while the port is reviewed.
	if cfg.NetworkIsolation {
		if !allowIsolation {
			log.Fatal().Str("context", "Startup").Msg("network isolation forward-port is not yet qualified; refusing to serve an unenforced endpoint")
		}
		if err := a.InitializeNetworkIsolation(ctx); err != nil {
			log.Fatal().Err(err).Msg("Unable to initialize network isolation")
		}
		defer a.StopNetworkIsolation()
		go func() {
			select {
			case <-ctx.Done():
			case <-a.NetworkIsolationDone():
				if ctx.Err() == nil {
					log.Error().Msg("Network isolation controller stopped; withdrawing API")
					stop()
				}
			}
		}()
	}

	// Containers and volumes an earlier d2k release created: record what
	// this release reads. A failure leaves them as they are; d2k still runs.
	if err := a.MigrateLegacyObjects(ctx, cfg.SwarmMode); err != nil {
		log.Error().Str("context", "Startup").Err(err).Msg("Unable to migrate the containers and volumes of an earlier d2k release")
	}
	if err := a.MigrateSecurityTranslation(ctx); err != nil {
		log.Error().Str("context", "Startup").Err(err).Msg("Unable to update the pod security settings of containers an earlier d2k release created")
	}

	a.LogPodSecurityLevel(ctx)
	a.LogNFSStorageClasses(ctx)
	go a.RecordEvents(ctx)

	serverCfg := server.Config{
		Insecure:   cfg.Insecure,
		Port:       cfg.Port,
		TLSPort:    cfg.TLSPort,
		CertFile:   cfg.TLSCertFile,
		KeyFile:    cfg.TLSKeyFile,
		CAFile:     cfg.TLSCAFile,
		SocketPath: cfg.SocketPath,
		HealthPort: cfg.HealthPort,
	}
	defaultProjection := cfg.TLSCertFile == "/etc/d2k/tls/tls.crt" && cfg.TLSKeyFile == "/etc/d2k/tls/tls.key" && cfg.TLSCAFile == "/etc/d2k/tls/ca.crt"
	if _, err := os.Stat(cfg.TLSCertFile); !cfg.Insecure && errors.Is(err, os.ErrNotExist) {
		if !defaultProjection {
			log.Fatal().Err(err).Msg("Custom TLS certificate path is missing; install the configured certificate files")
		}
		// No d2k-tls Secret mounted: a new install, or an upgrade from a
		// release without mTLS. Use the Secret if it exists by now, or create
		// the certificates.
		material, created, err := a.EnsureTLS(ctx, cfg.TLSSANs)
		if err != nil {
			log.Fatal().Str("context", "Startup").Err(err).Msg("No TLS certificates mounted, and unable to create them (set D2K_INSECURE=true to serve without TLS)")
		}
		if created {
			log.Warn().Str("context", "Startup").Strs("names", cfg.TLSSANs).
				Msgf("Created d2k's certificates in Secrets %[1]s and %[2]s. Docker clients need the client certificate: kubectl -n %[3]s get secret %[2]s -o jsonpath='{.data.cert\\.pem}' | base64 -d > cert.pem (likewise key.pem and ca.pem)", adapter.TLSSecretName, adapter.ClientTLSSecretName, cfg.Namespace)
		}
		serverCfg.CertPEM, serverCfg.KeyPEM, serverCfg.CAPEM = material.Cert, material.Key, material.CA
	}

	// A generated Secret can be mounted while its first-start transaction is
	// still pending. Check the API before opening a listener in the default
	// projected volume configuration.
	if !cfg.Insecure && serverCfg.CertPEM == nil && defaultProjection {
		material, _, err := a.RecoverMountedTLS(ctx, cfg.TLSSANs)
		if err != nil {
			log.Fatal().Err(err).Msg("Unable to recover pending mounted TLS material")
		}
		if material.Cert != nil {
			serverCfg.CertPEM, serverCfg.KeyPEM, serverCfg.CAPEM = material.Cert, material.Key, material.CA
		}
	}
	if serverCfg.CertPEM != nil {
		// Kubelet projects the Secret independently of this process. Never
		// open a listener using an indefinitely cached bootstrap generation.
		projectCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
		err := waitForTLSProjection(projectCtx, serverCfg)
		cancel()
		if err != nil {
			log.Fatal().Err(err).Msg("Committed TLS generation was not projected; verify the d2k-tls volume")
		}
		serverCfg.CertPEM, serverCfg.KeyPEM, serverCfg.CAPEM = nil, nil, nil
	}
	if err := a.ValidateSwarmHealthMode(ctx); err != nil {
		log.Fatal().Err(err).Msg("Unable to validate Swarm health controller mode")
	}
	if cfg.SwarmHealthController {
		if !cfg.SwarmMode {
			log.Fatal().Msg("Swarm health controller requires Swarm mode")
		}
		if err := a.StartHealthManager(ctx); err != nil {
			log.Fatal().Err(err).Msg("Unable to start Swarm health controller")
		}
		defer a.StopHealthManager()
		go func() {
			select {
			case <-ctx.Done():
			case <-a.HealthManagerDone():
				if ctx.Err() == nil {
					log.Error().Msg("Swarm health controller lost leadership; withdrawing API")
					stop()
				}
			}
		}()
	}
	if ctx.Err() != nil {
		return
	}
	handler := router.New(a, cfg.Namespace, cfg.SwarmMode)
	err = server.Run(ctx, serverCfg, handler)
	if err != nil {
		log.Fatal().Str("context", "Startup").Err(err).Msg("Server error")
	}
	log.Info().Str("context", "Startup").Msg("Stopped")
}

func networkMigrate(args []string) {
	fs := flag.NewFlagSet("network migrate", flag.ExitOnError)
	apply := fs.Bool("apply", false, "apply the reviewed stopped-workload migration")
	confirm := fs.String("confirm", "", "exact digest from a read-only preview")
	_ = fs.Parse(args)
	if fs.NArg() != 0 || (*apply && *confirm == "") || (!*apply && *confirm != "") {
		exitUsage()
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	var cfg config.Config
	if err := envconfig.Process(ctx, &cfg); err != nil {
		log.Fatal().Err(err).Msg("Unable to parse configuration")
	}
	if !cfg.NetworkIsolation {
		log.Fatal().Msg("Set explicit isolation configuration before preview or migration")
	}
	a, err := adapter.NewKubernetesDockerAdapter(&adapter.Options{Config: &cfg})
	if err != nil {
		log.Fatal().Err(err).Msg("Unable to create adapter")
	}
	if *apply {
		if err := a.ApplyLegacyNetworkIsolation(ctx, *confirm); err != nil {
			log.Fatal().Err(err).Msg("Migration did not complete; keep workloads stopped")
		}
		fmt.Println("Metadata migration completed. Keep workloads stopped until policy cutover is qualified.")
		return
	}
	plan, err := a.PlanLegacyNetworkIsolation(ctx)
	if err != nil {
		log.Fatal().Err(err).Msg("Migration preflight failed")
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(plan); err != nil {
		log.Fatal().Err(err).Msg("Unable to write migration plan")
	}
}

func waitForTLSProjection(ctx context.Context, cfg server.Config) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cert, certErr := os.ReadFile(cfg.CertFile)
		key, keyErr := os.ReadFile(cfg.KeyFile)
		ca, caErr := os.ReadFile(cfg.CAFile)
		if certErr == nil && keyErr == nil && caErr == nil && bytes.Equal(cert, cfg.CertPEM) && bytes.Equal(key, cfg.KeyPEM) && bytes.Equal(ca, cfg.CAPEM) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func serviceBind(args []string) {
	fs := flag.NewFlagSet("service bind", flag.ExitOnError)
	service := fs.String("service", "", "legacy Kubernetes Service name")
	deployment := fs.String("deployment", "", "reviewed owning Deployment name")
	apply := fs.Bool("apply", false, "apply the reviewed binding")
	confirm := fs.String("confirm", "", "digest from read-only preview")
	_ = fs.Parse(args)
	if fs.NArg() != 0 || *service == "" || *deployment == "" || (*apply && *confirm == "") || (!*apply && *confirm != "") {
		exitUsage()
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	var cfg config.Config
	if err := envconfig.Process(ctx, &cfg); err != nil {
		log.Fatal().Err(err).Msg("Unable to parse configuration")
	}
	a, err := adapter.NewKubernetesDockerAdapter(&adapter.Options{Config: &cfg})
	if err != nil {
		log.Fatal().Err(err).Msg("Unable to create adapter")
	}
	if *apply {
		if err := a.ApplyLegacyServiceBinding(ctx, *service, *deployment, *confirm); err != nil {
			log.Fatal().Err(err).Msg("Legacy Service binding did not complete")
		}
		fmt.Println("Reviewed Service binding completed")
		return
	}
	plan, err := a.PlanLegacyServiceBinding(ctx, *service, *deployment)
	if err != nil {
		log.Fatal().Err(err).Msg("Legacy Service binding preflight failed")
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(plan); err != nil {
		log.Fatal().Err(err).Msg("Unable to write Service binding plan")
	}
}
