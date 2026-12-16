package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadDefaultsJSONEnvAndSecrets(t *testing.T) {
	dir := t.TempDir()
	secretFile := filepath.Join(dir, "provider.tok")
	if err := os.WriteFile(secretFile, []byte("  mounted-secret\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "config.json")
	cfgJSON := `{
  "version": "v1",
  "profile": "local",
  "listen": {"address": "127.0.0.1:9090", "readHeaderTimeoutSec": 5, "shutdownTimeoutSec": 5},
  "database": {"driver": "local", "localStateDir": "` + filepath.Join(dir, "state") + `"},
  "storage": {"driver": "local", "localDir": "` + filepath.Join(dir, "fits") + `"},
  "identity": {"mode": "local", "localOwner": "local-owner"},
  "providers": {
    "ext": {
      "endpoint": "http://127.0.0.1:9091",
      "audience": "ext-aud",
      "allowLoopbackHttp": true,
      "scopes": {"fit": "f", "mean": "m", "sample": "sa", "scale": "sc"},
      "tokenSecretFile": "` + secretFile + `"
    }
  },
  "worker": {"id": "w1", "concurrency": 3, "replicateWorkers": 4}
}`
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0600); err != nil {
		t.Fatal(err)
	}

	env := map[string]string{
		"CADTS_WORKERS":              "5",
		"CADTS_PER_CONNECTION_LIMIT": "6",
		"CADTS_MAX_RETRIES":          "4",
	}
	cfg, err := Load(cfgPath, func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen.Address != "127.0.0.1:9090" || cfg.Worker.Concurrency != 5 || cfg.Worker.ReplicateWorkers != 4 ||
		cfg.Worker.PerConnectionLimit != 6 || cfg.Worker.MaxRetries != 4 {
		t.Fatalf("unexpected loaded config: %+v", cfg)
	}
	if err := cfg.Validate(RoleAPI); err != nil {
		t.Fatalf("valid local API config failed validation: %v", err)
	}
	conns, tokens, err := cfg.ResolveProviders()
	if err != nil {
		t.Fatal(err)
	}
	if conns["ext"].Endpoint != "http://127.0.0.1:9091" || tokens["ext"] != "mounted-secret" {
		t.Fatalf("unexpected resolved provider/token: %+v %+v", conns, tokens)
	}

	badPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badPath, []byte(`{"version":"v1","unknownField":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(badPath, nil); err == nil {
		t.Fatal("expected unknown JSON field rejection")
	}
}

func TestProviderAliasesAndValidation(t *testing.T) {
	cfg := DefaultLocal()
	cfg.Providers["primary"] = ProviderConfig{
		Endpoint: "https://models.example.com",
		Audience: "models-aud",
		Scopes:   map[string]string{"fit": "fit", "mean": "mean", "sample": "sample", "scale": "scale"},
		Token:    "tok",
	}
	cfg.Providers["alias"] = ProviderConfig{AliasOf: "primary"}

	conns, tokens, err := cfg.ResolveProviders()
	if err != nil {
		t.Fatal(err)
	}
	if conns["alias"].Endpoint != "https://models.example.com" || tokens["alias"] != "tok" {
		t.Fatalf("alias resolution failed: %+v %+v", conns, tokens)
	}
	meta, err := cfg.ResolveProviderMetadata()
	if err != nil || meta.CanonicalIDs["alias"] != "primary" || meta.Namespaces["primary"] != "primary" {
		t.Fatalf("unexpected provider metadata: %+v err=%v", meta, err)
	}

	// Cycle detection.
	cfg.Providers["a"] = ProviderConfig{AliasOf: "b"}
	cfg.Providers["b"] = ProviderConfig{AliasOf: "a"}
	if _, _, err := cfg.ResolveProviders(); err == nil || !strings.Contains(err.Error(), "cyclic") {
		t.Fatalf("expected cyclic alias error, got %v", err)
	}

	// Missing alias target.
	delete(cfg.Providers, "a")
	delete(cfg.Providers, "b")
	cfg.Providers["broken"] = ProviderConfig{AliasOf: "missing"}
	if _, _, err := cfg.ResolveProviders(); err == nil || !strings.Contains(err.Error(), "unknown provider") {
		t.Fatalf("expected unknown alias target error, got %v", err)
	}
}

func TestHostedValidationAcrossRoles(t *testing.T) {
	validHosted := func() Config {
		return Config{
			Version: Version,
			Profile: ProfileHosted,
			Listen:  ListenConfig{Address: ":8080", AllowNonLoopback: true, ReadHeaderTimeoutSec: 5, ShutdownTimeoutSec: 15},
			Web:     WebConfig{PublicOrigin: "https://cadts.company.test", TrustedProxyCIDRs: []string{"10.0.0.0/8"}},
			Database: DatabaseConfig{
				Driver:        "postgres",
				DSNSecretFile: "/var/run/secrets/db-dsn",
			},
			Storage: StorageConfig{
				Driver: "s3",
				Bucket: "cadts-payloads",
			},
			Identity: IdentityConfig{
				Mode:              "oidc",
				IssuerURL:         "https://idp.company.test",
				ClientID:          "cadts-web",
				SessionSecretFile: "/var/run/secrets/session",
			},
			Providers: map[string]ProviderConfig{
				"company": {
					Endpoint: "https://models.company.test",
					Audience: "company-models",
					Scopes:   map[string]string{"fit": "fit", "mean": "mean", "sample": "sample", "scale": "scale"},
				},
			},
			Worker: WorkerConfig{ID: "w-1", Concurrency: 2, ReplicateWorkers: 4, LeaseTTLSec: 45, HeartbeatMs: 5000, PollIntervalMs: 1000, DrainTimeoutSec: 30},
		}
	}

	cfg := validHosted()
	for _, role := range []Role{RoleAPI, RoleWorker, RoleMigrate, RoleImport} {
		if err := cfg.Validate(role); err != nil {
			t.Fatalf("valid hosted %s failed validation: %v", role, err)
		}
	}

	// Hosted forbids embedded local owner identity.
	badOwner := validHosted()
	badOwner.Identity.LocalOwner = "local-owner"
	if err := badOwner.Validate(RoleAPI); err == nil {
		t.Fatal("expected hosted validation to reject localOwner")
	}

	// Hosted API requires HTTPS publicOrigin.
	badOrigin := validHosted()
	badOrigin.Web.PublicOrigin = "http://cadts.company.test"
	if err := badOrigin.Validate(RoleAPI); err == nil {
		t.Fatal("expected hosted API to require HTTPS publicOrigin")
	}

	// Reference-provider requires token.
	refCfg := DefaultLocal()
	if err := refCfg.Validate(RoleReferenceProvider); err == nil {
		t.Fatal("expected reference-provider without token to fail")
	}
	refCfg.Providers["reference"] = ProviderConfig{Token: "secret"}
	if err := refCfg.Validate(RoleReferenceProvider); err != nil {
		t.Fatalf("reference-provider with token failed: %v", err)
	}
}

func TestWorkerHealthAddressAndReadinessTimeoutEnv(t *testing.T) {
	cfg, err := Load("", func(key string) string {
		switch key {
		case "CADTS_PROFILE":
			return ProfileLocal
		case "CADTS_WORKER_HEALTH_ADDRESS":
			return "127.0.0.1:9091"
		case "CADTS_READINESS_TIMEOUT_SEC":
			return "4"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Worker.HealthAddress != "127.0.0.1:9091" || cfg.Listen.ReadinessTimeoutSec != 4 {
		t.Fatalf("unexpected health/readiness config: %+v / %+v", cfg.Worker.HealthAddress, cfg.Listen.ReadinessTimeoutSec)
	}
}
