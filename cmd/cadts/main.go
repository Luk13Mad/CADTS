package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/Luk13Mad/cadts/internal/auth"
	"github.com/Luk13Mad/cadts/internal/config"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/postgres"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
	"github.com/Luk13Mad/cadts/internal/remote"
	"github.com/Luk13Mad/cadts/internal/runtime"
	"github.com/Luk13Mad/cadts/internal/telemetry"
	"github.com/Luk13Mad/cadts/internal/workbench"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runCommand(ctx, os.Args[1:], os.Getenv, nil); err != nil {
		log.Fatal(err)
	}
}

func runCommand(ctx context.Context, args []string, getenv func(string) string, onReady func(string)) error {
	if getenv == nil {
		getenv = os.Getenv
	}
	subcommand := string(config.RoleLocal)
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		subcommand = args[0]
		args = args[1:]
	}
	switch config.Role(subcommand) {
	case config.RoleLocal:
		return runLocal(ctx, args, getenv, onReady)
	case config.RoleAPI:
		return runAPI(ctx, args, getenv, onReady)
	case config.RoleWorker:
		return runWorker(ctx, args, getenv, onReady)
	case config.RoleReferenceProvider:
		return runReferenceProvider(ctx, args, getenv, onReady)
	case config.RoleMigrate:
		return runMigrate(ctx, args, getenv)
	case config.RoleImport:
		return runImport(ctx, args, getenv, os.Stdout)
	case "client":
		return runClient(ctx, args, getenv, os.Stdout)
	default:
		return fmt.Errorf("unknown subcommand %q (expected local, api, worker, reference-provider, migrate, import, or client)", subcommand)
	}
}

type commonFlags struct {
	configPath   string
	dataDir      string
	listen       string
	providerURL  string
	connectionID string
	catalogPath  string
}

func registerCommonFlags(fs *flag.FlagSet, defaults config.Config) *commonFlags {
	f := &commonFlags{}
	fs.StringVar(&f.configPath, "config", "", "optional JSON startup config file")
	fs.StringVar(&f.dataDir, "data", "", "local workspace directory (overrides config paths)")
	fs.StringVar(&f.listen, "listen", defaults.Listen.Address, "HTTP listen address")
	fs.StringVar(&f.providerURL, "provider-url", "", "optional external provider URL")
	fs.StringVar(&f.connectionID, "connection-id", "", "stable identity for the external artifact namespace")
	fs.StringVar(&f.catalogPath, "catalog", defaults.Catalog.Path, "optional external provider catalog JSON")
	return f
}

func (f *commonFlags) applyTo(fs *flag.FlagSet, cfg *config.Config, getenv func(string) string) {
	visited := make(map[string]bool)
	fs.Visit(func(fl *flag.Flag) { visited[fl.Name] = true })
	if visited["data"] && f.dataDir != "" {
		cfg.Database.LocalStateDir = filepath.Join(f.dataDir, "state")
		cfg.Storage.LocalDir = filepath.Join(f.dataDir, "fits")
	}
	if visited["listen"] && f.listen != "" {
		cfg.Listen.Address = f.listen
	}
	if visited["catalog"] {
		cfg.Catalog.Path = f.catalogPath
	}
	if f.providerURL != "" {
		connID := f.connectionID
		if connID == "" {
			connID = "reference"
		}
		entry := cfg.Providers[connID]
		entry.Endpoint = f.providerURL
		entry.AllowLoopbackHTTP = true
		if entry.Audience == "" {
			entry.Audience = "cadts-reference"
		}
		if len(entry.Scopes) == 0 {
			entry.Scopes = map[string]string{"fit": "fit", "mean": "mean", "sample": "sample", "scale": "scale"}
		}
		if entry.Token == "" {
			if tok := getenv("CADTS_PROVIDER_TOKEN"); tok != "" {
				entry.Token = tok
			}
		}
		cfg.Providers[connID] = entry
	}
}

func loadCatalog(catalogPath string) (process.CatalogSnapshot, error) {
	catalog := reference.Catalog()
	if catalogPath == "" {
		return catalog, nil
	}
	encoded, err := os.ReadFile(catalogPath)
	if err != nil {
		return process.CatalogSnapshot{}, err
	}
	var external process.CatalogSnapshot
	if err := json.Unmarshal(encoded, &external); err != nil {
		return process.CatalogSnapshot{}, fmt.Errorf("read provider catalog: %w", err)
	}
	catalog.Models = external.Models
	for name, descriptor := range external.Operations {
		catalog.Operations[name] = descriptor
	}
	return catalog, nil
}

func buildTransport(connections map[string]remote.Connection, tokens map[string]string, rec *telemetry.Recorder) remote.Transport {
	return remote.Transport{
		Connections: connections,
		Telemetry:   rec,
		Credentials: remote.CredentialFunc(func(_ context.Context, _ model.Caller, id string, _ remote.Connection, _ string) (string, error) {
			return tokens[id], nil
		}),
	}
}

func connEnabledMap(connections map[string]remote.Connection) map[string]bool {
	enabled := make(map[string]bool, len(connections))
	for id := range connections {
		enabled[id] = true
	}
	return enabled
}

func runLocal(ctx context.Context, args []string, getenv func(string) string, onReady func(string)) error {
	fs := flag.NewFlagSet("local", flag.ContinueOnError)
	cfg, err := config.Load("", getenv)
	if err != nil {
		return err
	}
	common := registerCommonFlags(fs, cfg)
	webDir := fs.String("web", cfg.Web.StaticDir, "Angular production build directory")
	workers := fs.Int("workers", cfg.Worker.Concurrency, "maximum concurrent jobs")
	replicateWorkers := fs.Int("replicate-workers", cfg.Worker.ReplicateWorkers, "maximum bootstrap workers per training job")
	referenceOnly := fs.Bool("reference-only", false, "serve the local reference provider")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if common.configPath != "" {
		cfg, err = config.Load(common.configPath, getenv)
		if err != nil {
			return err
		}
	}
	visited := make(map[string]bool)
	fs.Visit(func(fl *flag.Flag) { visited[fl.Name] = true })
	common.applyTo(fs, &cfg, getenv)
	if visited["web"] {
		cfg.Web.StaticDir = *webDir
	}
	if visited["workers"] {
		cfg.Worker.Concurrency = *workers
	}
	if visited["replicate-workers"] {
		cfg.Worker.ReplicateWorkers = *replicateWorkers
	}

	if *referenceOnly {
		if common.providerURL != "" {
			return fmt.Errorf("reference-only mode does not accept -provider-url")
		}
		if err := cfg.Validate(config.RoleReferenceProvider); err != nil {
			return err
		}
		return serveReferenceProvider(ctx, cfg, getenv, onReady)
	}

	if err := cfg.Validate(config.RoleLocal); err != nil {
		return err
	}
	rec := telemetry.NewRecorder(os.Stderr, "cadts-local")
	readiness := runtime.NewReadinessState(time.Duration(cfg.Listen.ReadinessTimeoutSec) * time.Second)
	backend := reference.Provider{Directory: cfg.Storage.LocalDir}
	if common.providerURL == "" && len(cfg.Providers) == 0 {
		token := rand.Text()
		listener, err := listenAddress("127.0.0.1:0", false)
		if err != nil {
			return err
		}
		server := &http.Server{Handler: providerHandler(backend, token, rec), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
				log.Printf("reference server: %v", err)
			}
		}()
		defer shutdown(server, 5*time.Second)
		cfg.Providers["reference"] = config.ProviderConfig{
			Endpoint:          "http://" + listener.Addr().String(),
			Audience:          "cadts-reference",
			AllowLoopbackHTTP: true,
			Scopes:            map[string]string{"fit": "fit", "mean": "mean", "sample": "sample", "scale": "scale"},
			Token:             token,
		}
	} else if common.providerURL != "" {
		tok := getenv("CADTS_PROVIDER_TOKEN")
		if tok == "" || common.connectionID == "" || common.connectionID == "reference" {
			return fmt.Errorf("external provider requires CADTS_PROVIDER_TOKEN and a distinct -connection-id")
		}
	}

	connections, tokens, err := cfg.ResolveProviders()
	if err != nil {
		return err
	}
	catalog, err := loadCatalog(cfg.Catalog.Path)
	if err != nil {
		return err
	}
	store, err := workbench.OpenStore(cfg.Database.LocalStateDir)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Bootstrap("local", cfg.Identity.LocalOwner); err != nil {
		return err
	}
	transport := buildTransport(connections, tokens, rec)
	runner := newRunner(store, transport, cfg.Worker, rec)
	admitCtx, stopAdmit := context.WithCancel(ctx)
	defer stopAdmit()
	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	stopWorkers := runner.StartDrainable(admitCtx, runCtx)
	defer func() {
		drainWorker(stopAdmit, cancelRun, stopWorkers, cfg.Worker.DrainTimeoutSec)
	}()
	api := workbench.API{
		Repo: store, Catalog: catalog, Connections: connEnabledMap(connections),
		Origin:    cfg.OriginPolicy(),
		Telemetry: rec,
		Identify:  func(*http.Request) (string, error) { return cfg.Identity.LocalOwner, nil },
	}
	mux := http.NewServeMux()
	mountOpsEndpoints(mux, readiness, rec)
	mountAPIHandlers(mux, api.Handler())
	if cfg.Web.StaticDir != "" {
		mux.Handle("/", workbenchFiles(cfg.Web.StaticDir))
	}
	return servingWithProbes(ctx, cfg.Listen, cfg.OriginPolicy(), mux, readiness, onReady)
}

func runAPI(ctx context.Context, args []string, getenv func(string) string, onReady func(string)) error {
	fs := flag.NewFlagSet("api", flag.ContinueOnError)
	cfg, err := config.Load("", getenv)
	if err != nil {
		return err
	}
	common := registerCommonFlags(fs, cfg)
	webDir := fs.String("web", cfg.Web.StaticDir, "optional Angular production build directory")
	publicOrigin := fs.String("public-origin", cfg.Web.PublicOrigin, "configured HTTPS/HTTP public origin")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if common.configPath != "" {
		cfg, err = config.Load(common.configPath, getenv)
		if err != nil {
			return err
		}
	}
	visited := make(map[string]bool)
	fs.Visit(func(fl *flag.Flag) { visited[fl.Name] = true })
	common.applyTo(fs, &cfg, getenv)
	if visited["web"] {
		cfg.Web.StaticDir = *webDir
	}
	if visited["public-origin"] {
		cfg.Web.PublicOrigin = *publicOrigin
	}
	if err := cfg.Validate(config.RoleAPI); err != nil {
		return err
	}
	connections, _, err := cfg.ResolveProviders()
	if err != nil {
		return err
	}
	meta, err := cfg.ResolveProviderMetadata()
	if err != nil {
		return err
	}
	catalog, err := loadCatalog(cfg.Catalog.Path)
	if err != nil {
		return err
	}
	rec := telemetry.NewRecorder(os.Stderr, "cadts-api")
	readiness := runtime.NewReadinessState(time.Duration(cfg.Listen.ReadinessTimeoutSec) * time.Second)
	if cfg.Profile == config.ProfileHosted {
		repo, s3Store, db, err := openHostedDeps(ctx, cfg, getenv)
		if err != nil {
			return err
		}
		defer db.Close()
		readiness.AddCheck(runtime.ReadinessCheck{
			Name:  "postgres",
			Check: func(c context.Context) error { return postgres.CheckSchema(c, db) },
		})
		readiness.AddCheck(runtime.ReadinessCheck{
			Name:  "object_store",
			Check: func(c context.Context) error { return s3Store.Ping(c) },
		})
		authStore, clientSecret, err := openHostedAuth(cfg, db)
		if err != nil {
			return err
		}
		oidcAuth, err := buildHostedAuthenticator(cfg, authStore, clientSecret)
		if err != nil {
			return err
		}
		api := workbench.API{
			Repo:                 repo,
			Catalog:              catalog,
			Connections:          connEnabledMap(connections),
			CanonicalConnections: meta.CanonicalIDs,
			ProviderNamespaces:   meta.Namespaces,
			AuthorizedRecipes:    meta.AuthorizedRecipes,
			Origin:               cfg.OriginPolicy(),
			Identify:             oidcAuth.Identify,
			Telemetry:            rec,
		}
		mux := http.NewServeMux()
		mountOpsEndpoints(mux, readiness, rec)
		mux.Handle("/auth/", oidcAuth.Handler())
		mountAPIHandlers(mux, api.Handler())
		if cfg.Web.StaticDir != "" {
			mux.Handle("/", workbenchFiles(cfg.Web.StaticDir))
		}
		return servingWithProbes(ctx, cfg.Listen, cfg.OriginPolicy(), mux, readiness, onReady)
	}
	store, err := workbench.OpenStore(cfg.Database.LocalStateDir)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Bootstrap("local", cfg.Identity.LocalOwner); err != nil {
		return err
	}
	api := workbench.API{
		Repo: store, Catalog: catalog, Connections: connEnabledMap(connections),
		CanonicalConnections: meta.CanonicalIDs,
		ProviderNamespaces:   meta.Namespaces,
		AuthorizedRecipes:    meta.AuthorizedRecipes,
		Origin:               cfg.OriginPolicy(),
		Telemetry:            rec,
		Identify:             func(*http.Request) (string, error) { return cfg.Identity.LocalOwner, nil },
	}
	mux := http.NewServeMux()
	mountOpsEndpoints(mux, readiness, rec)
	mountAPIHandlers(mux, api.Handler())
	if cfg.Web.StaticDir != "" {
		mux.Handle("/", workbenchFiles(cfg.Web.StaticDir))
	}
	return servingWithProbes(ctx, cfg.Listen, cfg.OriginPolicy(), mux, readiness, onReady)
}

func runWorker(ctx context.Context, args []string, getenv func(string) string, onReady func(string)) error {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	cfg, err := config.Load("", getenv)
	if err != nil {
		return err
	}
	common := registerCommonFlags(fs, cfg)
	workers := fs.Int("workers", cfg.Worker.Concurrency, "maximum concurrent jobs")
	replicateWorkers := fs.Int("replicate-workers", cfg.Worker.ReplicateWorkers, "maximum bootstrap workers per training job")
	workerID := fs.String("worker-id", cfg.Worker.ID, "worker identity recorded on job leases")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if common.configPath != "" {
		cfg, err = config.Load(common.configPath, getenv)
		if err != nil {
			return err
		}
	}
	visited := make(map[string]bool)
	fs.Visit(func(fl *flag.Flag) { visited[fl.Name] = true })
	common.applyTo(fs, &cfg, getenv)
	if visited["workers"] {
		cfg.Worker.Concurrency = *workers
	}
	if visited["replicate-workers"] {
		cfg.Worker.ReplicateWorkers = *replicateWorkers
	}
	if visited["worker-id"] {
		cfg.Worker.ID = *workerID
	}
	if err := cfg.Validate(config.RoleWorker); err != nil {
		return err
	}
	connections, tokens, err := cfg.ResolveProviders()
	if err != nil {
		return err
	}
	meta, err := cfg.ResolveProviderMetadata()
	if err != nil {
		return err
	}
	rec := telemetry.NewRecorder(os.Stderr, "cadts-worker")
	readiness := runtime.NewReadinessState(time.Duration(cfg.Listen.ReadinessTimeoutSec) * time.Second)
	var stopHealth func()
	if cfg.Worker.HealthAddress != "" {
		opsMux := http.NewServeMux()
		mountOpsEndpoints(opsMux, readiness, rec)
		healthListen := config.ListenConfig{
			Address:              cfg.Worker.HealthAddress,
			AllowNonLoopback:     cfg.Listen.AllowNonLoopback,
			ReadHeaderTimeoutSec: cfg.Listen.ReadHeaderTimeoutSec,
			ShutdownTimeoutSec:   cfg.Listen.ShutdownTimeoutSec,
		}
		healthCtx, cancelHealth := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- servingWithProbes(healthCtx, healthListen, workbench.OriginPolicy{}, opsMux, readiness, nil)
		}()
		stopHealth = func() {
			cancelHealth()
			<-errCh
		}
	}
	defer func() {
		if stopHealth != nil {
			stopHealth()
		}
	}()

	admitCtx, stopAdmit := context.WithCancel(ctx)
	defer stopAdmit()
	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()

	if cfg.Profile == config.ProfileHosted {
		repo, s3Store, db, err := openHostedDeps(ctx, cfg, getenv)
		if err != nil {
			return err
		}
		defer db.Close()
		readiness.AddCheck(runtime.ReadinessCheck{
			Name:  "postgres",
			Check: func(c context.Context) error { return postgres.CheckSchema(c, db) },
		})
		readiness.AddCheck(runtime.ReadinessCheck{
			Name:  "object_store",
			Check: func(c context.Context) error { return s3Store.Ping(c) },
		})
		authStore, clientSecret, err := openHostedAuth(cfg, db)
		if err != nil {
			return err
		}
		transport := buildHostedTransport(cfg, connections, authStore, clientSecret, rec)
		runner := newRunner(repo, transport, cfg.Worker, rec)
		runner.ProviderNamespaces = meta.Namespaces
		stopWorkers := runner.StartDrainable(admitCtx, runCtx)
		if cfg.Worker.WaitingAuthTTLSec > 0 {
			go expireWaitingLoop(admitCtx, repo, time.Duration(cfg.Worker.WaitingAuthTTLSec)*time.Second)
		}
		readiness.SetReady(true)
		if onReady != nil {
			onReady(cfg.Worker.ID)
		}
		<-ctx.Done()
		readiness.StartDrain()
		drainWorker(stopAdmit, cancelRun, stopWorkers, cfg.Worker.DrainTimeoutSec)
		return nil
	}
	transport := buildTransport(connections, tokens, rec)
	store, err := workbench.OpenStore(cfg.Database.LocalStateDir)
	if err != nil {
		return err
	}
	defer store.Close()
	runner := newRunner(store, transport, cfg.Worker, rec)
	runner.ProviderNamespaces = meta.Namespaces
	stopWorkers := runner.StartDrainable(admitCtx, runCtx)
	readiness.SetReady(true)
	if onReady != nil {
		onReady(cfg.Worker.ID)
	}
	<-ctx.Done()
	readiness.StartDrain()
	drainWorker(stopAdmit, cancelRun, stopWorkers, cfg.Worker.DrainTimeoutSec)
	return nil
}

func drainWorker(stopAdmit, cancelRun, stopWorkers func(), drainTimeoutSec int) {
	stopAdmit()
	timeout := time.Duration(drainTimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	done := make(chan struct{})
	go func() {
		stopWorkersWithoutCancel := stopWorkers
		stopWorkersWithoutCancel()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		cancelRun()
		<-done
	}
}

func runReferenceProvider(ctx context.Context, args []string, getenv func(string) string, onReady func(string)) error {
	fs := flag.NewFlagSet("reference-provider", flag.ContinueOnError)
	cfg, err := config.Load("", getenv)
	if err != nil {
		return err
	}
	common := registerCommonFlags(fs, cfg)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if common.configPath != "" {
		cfg, err = config.Load(common.configPath, getenv)
		if err != nil {
			return err
		}
	}
	common.applyTo(fs, &cfg, getenv)
	if common.providerURL != "" {
		return fmt.Errorf("reference-provider does not accept -provider-url")
	}
	if err := cfg.Validate(config.RoleReferenceProvider); err != nil {
		return err
	}
	return serveReferenceProvider(ctx, cfg, getenv, onReady)
}

func expireWaitingLoop(ctx context.Context, repo *postgres.Repository, ttl time.Duration) {
	ticker := time.NewTicker(min(ttl/4, 5*time.Minute))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = repo.ExpireWaitingJobs(ctx, time.Now().UTC().Add(-ttl))
		}
	}
}

func serveReferenceProvider(ctx context.Context, cfg config.Config, getenv func(string) string, onReady func(string)) error {
	rec := telemetry.NewRecorder(os.Stderr, "cadts-reference-provider")
	readiness := runtime.NewReadinessState(time.Duration(cfg.Listen.ReadinessTimeoutSec) * time.Second)
	var backend reference.Provider
	if strings.EqualFold(cfg.Storage.Driver, "s3") {
		artifactStore, err := openReferenceArtifactStore(cfg, getenv)
		if err != nil {
			return err
		}
		backend = reference.Provider{Store: artifactStore}
		readiness.AddCheck(runtime.ReadinessCheck{
			Name:  "artifact_store",
			Check: func(c context.Context) error { return artifactStore.Ping(c) },
		})
	} else {
		backend = reference.Provider{Directory: cfg.Storage.LocalDir}
		readiness.AddCheck(runtime.ReadinessCheck{
			Name: "artifact_dir",
			Check: func(context.Context) error {
				return os.MkdirAll(cfg.Storage.LocalDir, 0700)
			},
		})
	}

	var apiHandler http.Handler
	if cfg.Identity.Mode == "oidc" {
		jwtAuth := auth.JWTAuthorizer{
			JWKS: &auth.JWKSClient{
				IssuerURL:         cfg.Identity.IssuerURL,
				AllowLoopbackHTTP: cfg.Identity.AllowLoopbackHTTP,
			},
			Audience: cfg.Identity.Audience,
		}
		apiHandler = providerHandlerWithAuth(backend, jwtAuth.Authorize, rec)
	} else {
		token, err := config.ResolveSecret(cfg.Providers["reference"].Token, cfg.Providers["reference"].TokenSecretFile)
		if err != nil {
			return err
		}
		if token == "" {
			return fmt.Errorf("reference-provider requires a bearer token")
		}
		apiHandler = providerHandler(backend, token, rec)
	}
	mux := http.NewServeMux()
	mountOpsEndpoints(mux, readiness, rec)
	mux.Handle("/", apiHandler)
	return servingWithProbes(ctx, cfg.Listen, workbench.OriginPolicy{}, mux, readiness, onReady)
}

func runMigrate(ctx context.Context, args []string, getenv func(string) string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	cfg, err := config.Load("", getenv)
	if err != nil {
		return err
	}
	common := registerCommonFlags(fs, cfg)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if common.configPath != "" {
		cfg, err = config.Load(common.configPath, getenv)
		if err != nil {
			return err
		}
	}
	common.applyTo(fs, &cfg, getenv)
	if err := cfg.Validate(config.RoleMigrate); err != nil {
		return err
	}
	if cfg.Profile == config.ProfileHosted {
		db, err := openPostgresDB(ctx, cfg)
		if err != nil {
			return err
		}
		defer db.Close()
		applied, err := postgres.Migrate(ctx, db)
		if err != nil {
			return err
		}
		log.Printf("applied %d schema migration(s): %v", len(applied), applied)
		return nil
	}
	store, err := workbench.OpenStore(cfg.Database.LocalStateDir)
	if err != nil {
		return err
	}
	defer store.Close()
	return store.Bootstrap("local", cfg.Identity.LocalOwner)
}

func newRunner(repo workbench.WorkerRepository, transport remote.Backend, w config.WorkerConfig, rec *telemetry.Recorder) workbench.Runner {
	return workbench.Runner{
		Repo:               repo,
		Transport:          transport,
		WorkerID:           w.ID,
		Workers:            w.Concurrency,
		ReplicateWorkers:   w.ReplicateWorkers,
		PerConnectionLimit: w.PerConnectionLimit,
		MaxRetries:         w.MaxRetries,
		RetryBaseDelay:     time.Duration(w.RetryBaseDelayMs) * time.Millisecond,
		RetryMaxDelay:      time.Duration(w.RetryMaxDelayMs) * time.Millisecond,
		LeaseTTL:           time.Duration(w.LeaseTTLSec) * time.Second,
		HeartbeatInterval:  time.Duration(w.HeartbeatMs) * time.Millisecond,
		PollInterval:       time.Duration(w.PollIntervalMs) * time.Millisecond,
		Telemetry:          rec,
	}
}
