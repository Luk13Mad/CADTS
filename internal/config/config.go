package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/Luk13Mad/cadts/internal/remote"
	"github.com/Luk13Mad/cadts/internal/workbench"
)

const (
	Version       = "v1"
	ProfileLocal  = "local"
	ProfileHosted = "hosted"
)

type Role string

const (
	RoleLocal             Role = "local"
	RoleAPI               Role = "api"
	RoleWorker            Role = "worker"
	RoleReferenceProvider Role = "reference-provider"
	RoleMigrate           Role = "migrate"
	RoleImport            Role = "import"
)

type Config struct {
	Version   string                    `json:"version"`
	Profile   string                    `json:"profile"`
	Listen    ListenConfig              `json:"listen"`
	Web       WebConfig                 `json:"web"`
	Database  DatabaseConfig            `json:"database"`
	Storage   StorageConfig             `json:"storage"`
	Identity  IdentityConfig            `json:"identity"`
	Catalog   CatalogConfig             `json:"catalog"`
	Providers map[string]ProviderConfig `json:"providers"`
	Worker    WorkerConfig              `json:"worker"`
}

type ListenConfig struct {
	Address              string `json:"address"`
	AllowNonLoopback     bool   `json:"allowNonLoopback,omitempty"`
	ReadHeaderTimeoutSec int    `json:"readHeaderTimeoutSec"`
	ShutdownTimeoutSec   int    `json:"shutdownTimeoutSec"`
	ReadinessTimeoutSec  int    `json:"readinessTimeoutSec,omitempty"`
}

type WebConfig struct {
	StaticDir         string   `json:"staticDir,omitempty"`
	PublicOrigin      string   `json:"publicOrigin,omitempty"`
	TrustedProxyCIDRs []string `json:"trustedProxyCIDRs,omitempty"`
}

type DatabaseConfig struct {
	Driver        string `json:"driver"`
	LocalStateDir string `json:"localStateDir,omitempty"`
	DSN           string `json:"dsn,omitempty"`
	DSNSecretFile string `json:"dsnSecretFile,omitempty"`
}

type StorageConfig struct {
	Driver                string `json:"driver"`
	LocalDir              string `json:"localDir,omitempty"`
	Bucket                string `json:"bucket,omitempty"`
	Endpoint              string `json:"endpoint,omitempty"`
	Region                string `json:"region,omitempty"`
	Prefix                string `json:"prefix,omitempty"`
	ForcePathStyle        bool   `json:"forcePathStyle,omitempty"`
	CredentialsSecretFile string `json:"credentialsSecretFile,omitempty"`
}

type IdentityConfig struct {
	Mode              string `json:"mode"`
	LocalOwner        string `json:"localOwner,omitempty"`
	IssuerURL         string `json:"issuerUrl,omitempty"`
	ClientID          string `json:"clientId,omitempty"`
	ClientSecret      string `json:"clientSecret,omitempty"`
	ClientSecretFile  string `json:"clientSecretFile,omitempty"`
	RedirectURL       string `json:"redirectUrl,omitempty"`
	Audience          string `json:"audience,omitempty"`
	TokenEndpoint     string `json:"tokenEndpoint,omitempty"`
	AllowRefresh      bool   `json:"allowRefresh,omitempty"`
	AllowLoopbackHTTP bool   `json:"allowLoopbackHttp,omitempty"`
	SessionSecretFile string `json:"sessionSecretFile,omitempty"`
	GrantSecretFile   string `json:"grantSecretFile,omitempty"`
}

type CatalogConfig struct {
	Path string `json:"path,omitempty"`
}

type ProviderConfig struct {
	Endpoint          string            `json:"endpoint,omitempty"`
	Audience          string            `json:"audience,omitempty"`
	Scopes            map[string]string `json:"scopes,omitempty"`
	AllowLoopbackHTTP bool              `json:"allowLoopbackHttp,omitempty"`
	Token             string            `json:"token,omitempty"`
	TokenSecretFile   string            `json:"tokenSecretFile,omitempty"`
	Namespace         string            `json:"namespace,omitempty"`
	AuthorizedRecipes []string          `json:"authorizedRecipes,omitempty"`
	AliasOf           string            `json:"aliasOf,omitempty"`
}

type WorkerConfig struct {
	ID                 string `json:"id"`
	HealthAddress      string `json:"healthAddress,omitempty"`
	Concurrency        int    `json:"concurrency"`
	ReplicateWorkers   int    `json:"replicateWorkers"`
	PerConnectionLimit int    `json:"perConnectionLimit"`
	MaxRetries         int    `json:"maxRetries"`
	RetryBaseDelayMs   int    `json:"retryBaseDelayMs"`
	RetryMaxDelayMs    int    `json:"retryMaxDelayMs"`
	LeaseTTLSec        int    `json:"leaseTtlSec"`
	HeartbeatMs        int    `json:"heartbeatMs"`
	PollIntervalMs     int    `json:"pollIntervalMs"`
	DrainTimeoutSec    int    `json:"drainTimeoutSec"`
	WaitingAuthTTLSec  int    `json:"waitingAuthTtlSec"`
}

// DefaultLocal returns the default configuration for the local single-node workbench.
func DefaultLocal() Config {
	return Config{
		Version: Version,
		Profile: ProfileLocal,
		Listen: ListenConfig{
			Address:              "127.0.0.1:8080",
			ReadHeaderTimeoutSec: 5,
			ShutdownTimeoutSec:   5,
			ReadinessTimeoutSec:  2,
		},
		Web: WebConfig{
			StaticDir: "web/dist/workbench/browser",
		},
		Database: DatabaseConfig{
			Driver:        "local",
			LocalStateDir: filepath.Join(".cadts-local", "state"),
		},
		Storage: StorageConfig{
			Driver:   "local",
			LocalDir: filepath.Join(".cadts-local", "fits"),
		},
		Identity: IdentityConfig{
			Mode:       "local",
			LocalOwner: "local-owner",
		},
		Providers: map[string]ProviderConfig{},
		Worker: WorkerConfig{
			ID:                 "local-worker",
			Concurrency:        2,
			ReplicateWorkers:   2,
			PerConnectionLimit: 4,
			MaxRetries:         3,
			RetryBaseDelayMs:   500,
			RetryMaxDelayMs:    10000,
			LeaseTTLSec:        30,
			HeartbeatMs:        100,
			PollIntervalMs:     150,
			DrainTimeoutSec:    10,
		},
	}
}

func defaultHostedBase() Config {
	return Config{
		Version: Version,
		Profile: ProfileHosted,
		Listen: ListenConfig{
			AllowNonLoopback:     true,
			ReadHeaderTimeoutSec: 5,
			ShutdownTimeoutSec:   15,
			ReadinessTimeoutSec:  2,
		},
		Providers: map[string]ProviderConfig{},
		Worker: WorkerConfig{
			Concurrency:        2,
			ReplicateWorkers:   2,
			PerConnectionLimit: 4,
			MaxRetries:         3,
			RetryBaseDelayMs:   1000,
			RetryMaxDelayMs:    30000,
			LeaseTTLSec:        45,
			HeartbeatMs:        5000,
			PollIntervalMs:     1000,
			DrainTimeoutSec:    30,
			WaitingAuthTTLSec:  86400,
		},
	}
}

// Load reads an optional JSON config file (from configPath or CADTS_CONFIG)
// and applies environment overrides.
func Load(configPath string, getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	if configPath == "" {
		configPath = strings.TrimSpace(getenv("CADTS_CONFIG"))
	}
	var cfg Config
	if configPath != "" {
		encoded, err := os.ReadFile(configPath)
		if err != nil {
			return Config{}, fmt.Errorf("read config %q: %w", configPath, err)
		}
		var raw Config
		decoder := json.NewDecoder(bytes.NewReader(encoded))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&raw); err != nil {
			return Config{}, fmt.Errorf("decode config %q: %w", configPath, err)
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			return Config{}, fmt.Errorf("unexpected trailing data in config %q", configPath)
		}
		if strings.EqualFold(raw.Profile, ProfileHosted) || strings.EqualFold(getenv("CADTS_PROFILE"), ProfileHosted) {
			cfg = defaultHostedBase()
		} else {
			cfg = DefaultLocal()
		}
		decoder = json.NewDecoder(bytes.NewReader(encoded))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&cfg); err != nil {
			return Config{}, fmt.Errorf("decode config %q: %w", configPath, err)
		}
	} else if strings.EqualFold(strings.TrimSpace(getenv("CADTS_PROFILE")), ProfileHosted) {
		cfg = defaultHostedBase()
	} else {
		cfg = DefaultLocal()
	}

	if err := applyEnv(&cfg, getenv); err != nil {
		return Config{}, err
	}
	if cfg.Providers == nil {
		cfg.Providers = map[string]ProviderConfig{}
	}
	return cfg, nil
}

func applyEnv(cfg *Config, getenv func(string) string) error {
	if v := strings.TrimSpace(getenv("CADTS_CONFIG_VERSION")); v != "" {
		cfg.Version = v
	}
	if v := strings.TrimSpace(getenv("CADTS_PROFILE")); v != "" {
		cfg.Profile = v
	}
	if v := strings.TrimSpace(getenv("CADTS_LISTEN")); v != "" {
		cfg.Listen.Address = v
	}
	if v := strings.TrimSpace(getenv("CADTS_ALLOW_NON_LOOPBACK")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid CADTS_ALLOW_NON_LOOPBACK %q: %w", v, err)
		}
		cfg.Listen.AllowNonLoopback = b
	}
	if v := strings.TrimSpace(getenv("CADTS_WEB_DIR")); v != "" {
		cfg.Web.StaticDir = v
	}
	if v := strings.TrimSpace(getenv("CADTS_PUBLIC_ORIGIN")); v != "" {
		cfg.Web.PublicOrigin = v
	}
	if v := strings.TrimSpace(getenv("CADTS_TRUSTED_PROXIES")); v != "" {
		parts := strings.Split(v, ",")
		cfg.Web.TrustedProxyCIDRs = cfg.Web.TrustedProxyCIDRs[:0]
		for _, part := range parts {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				cfg.Web.TrustedProxyCIDRs = append(cfg.Web.TrustedProxyCIDRs, trimmed)
			}
		}
	}
	if v := strings.TrimSpace(getenv("CADTS_DATA_DIR")); v != "" {
		cfg.Database.LocalStateDir = filepath.Join(v, "state")
		cfg.Storage.LocalDir = filepath.Join(v, "fits")
	}
	if v := strings.TrimSpace(getenv("CADTS_DB_DRIVER")); v != "" {
		cfg.Database.Driver = v
	}
	if v := strings.TrimSpace(getenv("CADTS_DB_DSN")); v != "" {
		cfg.Database.DSN = v
	}
	if v := strings.TrimSpace(getenv("CADTS_DB_DSN_FILE")); v != "" {
		cfg.Database.DSNSecretFile = v
	}
	if v := strings.TrimSpace(getenv("CADTS_STORAGE_DRIVER")); v != "" {
		cfg.Storage.Driver = v
	}
	if v := strings.TrimSpace(getenv("CADTS_STORAGE_BUCKET")); v != "" {
		cfg.Storage.Bucket = v
	}
	if v := strings.TrimSpace(getenv("CADTS_STORAGE_ENDPOINT")); v != "" {
		cfg.Storage.Endpoint = v
	}
	if v := strings.TrimSpace(getenv("CADTS_STORAGE_REGION")); v != "" {
		cfg.Storage.Region = v
	}
	if v := strings.TrimSpace(getenv("CADTS_STORAGE_PREFIX")); v != "" {
		cfg.Storage.Prefix = v
	}
	if v := strings.TrimSpace(getenv("CADTS_STORAGE_FORCE_PATH_STYLE")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid CADTS_STORAGE_FORCE_PATH_STYLE %q: %w", v, err)
		}
		cfg.Storage.ForcePathStyle = b
	}
	if v := strings.TrimSpace(getenv("CADTS_STORAGE_CREDENTIALS_FILE")); v != "" {
		cfg.Storage.CredentialsSecretFile = v
	}
	if v := strings.TrimSpace(getenv("CADTS_IDENTITY_MODE")); v != "" {
		cfg.Identity.Mode = v
	}
	if v := strings.TrimSpace(getenv("CADTS_OIDC_ISSUER")); v != "" {
		cfg.Identity.IssuerURL = v
	}
	if v := strings.TrimSpace(getenv("CADTS_OIDC_CLIENT_ID")); v != "" {
		cfg.Identity.ClientID = v
	}
	if v := strings.TrimSpace(getenv("CADTS_OIDC_CLIENT_SECRET_FILE")); v != "" {
		cfg.Identity.ClientSecretFile = v
	}
	if v := strings.TrimSpace(getenv("CADTS_OIDC_REDIRECT_URL")); v != "" {
		cfg.Identity.RedirectURL = v
	}
	if v := strings.TrimSpace(getenv("CADTS_OIDC_AUDIENCE")); v != "" {
		cfg.Identity.Audience = v
	}
	if v := strings.TrimSpace(getenv("CADTS_OIDC_TOKEN_ENDPOINT")); v != "" {
		cfg.Identity.TokenEndpoint = v
	}
	if v := strings.TrimSpace(getenv("CADTS_OIDC_ALLOW_REFRESH")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid CADTS_OIDC_ALLOW_REFRESH %q: %w", v, err)
		}
		cfg.Identity.AllowRefresh = b
	}
	if v := strings.TrimSpace(getenv("CADTS_SESSION_SECRET_FILE")); v != "" {
		cfg.Identity.SessionSecretFile = v
	}
	if v := strings.TrimSpace(getenv("CADTS_GRANT_SECRET_FILE")); v != "" {
		cfg.Identity.GrantSecretFile = v
	}
	if v := strings.TrimSpace(getenv("CADTS_CATALOG")); v != "" {
		cfg.Catalog.Path = v
	}
	if v := strings.TrimSpace(getenv("CADTS_WORKER_ID")); v != "" {
		cfg.Worker.ID = v
	}
	if v := strings.TrimSpace(getenv("CADTS_WORKER_HEALTH_ADDRESS")); v != "" {
		cfg.Worker.HealthAddress = v
	}
	for _, item := range []struct {
		env string
		dst *int
	}{
		{"CADTS_READINESS_TIMEOUT_SEC", &cfg.Listen.ReadinessTimeoutSec},
		{"CADTS_WORKERS", &cfg.Worker.Concurrency},
		{"CADTS_REPLICATE_WORKERS", &cfg.Worker.ReplicateWorkers},
		{"CADTS_PER_CONNECTION_LIMIT", &cfg.Worker.PerConnectionLimit},
		{"CADTS_MAX_RETRIES", &cfg.Worker.MaxRetries},
		{"CADTS_RETRY_BASE_DELAY_MS", &cfg.Worker.RetryBaseDelayMs},
		{"CADTS_RETRY_MAX_DELAY_MS", &cfg.Worker.RetryMaxDelayMs},
		{"CADTS_LEASE_TTL_SEC", &cfg.Worker.LeaseTTLSec},
		{"CADTS_HEARTBEAT_MS", &cfg.Worker.HeartbeatMs},
		{"CADTS_POLL_INTERVAL_MS", &cfg.Worker.PollIntervalMs},
		{"CADTS_DRAIN_TIMEOUT_SEC", &cfg.Worker.DrainTimeoutSec},
		{"CADTS_WAITING_AUTH_TTL_SEC", &cfg.Worker.WaitingAuthTTLSec},
	} {
		if raw := strings.TrimSpace(getenv(item.env)); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil {
				return fmt.Errorf("invalid %s %q: %w", item.env, raw, err)
			}
			*item.dst = n
		}
	}

	providerURL := strings.TrimSpace(getenv("CADTS_PROVIDER_URL"))
	connID := strings.TrimSpace(getenv("CADTS_CONNECTION_ID"))
	token := strings.TrimSpace(getenv("CADTS_PROVIDER_TOKEN"))
	tokenFile := strings.TrimSpace(getenv("CADTS_PROVIDER_TOKEN_FILE"))
	if providerURL != "" || connID != "" || token != "" || tokenFile != "" {
		if cfg.Providers == nil {
			cfg.Providers = map[string]ProviderConfig{}
		}
		targetID := connID
		if targetID == "" {
			targetID = "reference"
		}
		entry := cfg.Providers[targetID]
		if providerURL != "" {
			entry.Endpoint = providerURL
			entry.AllowLoopbackHTTP = true
			if entry.Audience == "" {
				entry.Audience = "cadts-reference"
			}
			if len(entry.Scopes) == 0 {
				entry.Scopes = map[string]string{"fit": "fit", "mean": "mean", "sample": "sample", "scale": "scale"}
			}
		}
		if token != "" {
			entry.Token = token
		}
		if tokenFile != "" {
			entry.TokenSecretFile = tokenFile
		}
		cfg.Providers[targetID] = entry
	}
	return nil
}

// ResolveSecret returns inline if non-empty, or reads and trims secretFile.
func ResolveSecret(inline, secretFile string) (string, error) {
	if inline != "" {
		return inline, nil
	}
	if strings.TrimSpace(secretFile) == "" {
		return "", nil
	}
	raw, err := os.ReadFile(secretFile)
	if err != nil {
		return "", fmt.Errorf("read secret file %q: %w", secretFile, err)
	}
	return strings.TrimSpace(string(raw)), nil
}

// OriginPolicy returns the configured workbench origin policy.
func (c Config) OriginPolicy() workbench.OriginPolicy {
	return workbench.OriginPolicy{
		PublicOrigin:      c.Web.PublicOrigin,
		TrustedProxyCIDRs: c.Web.TrustedProxyCIDRs,
	}
}

// ProviderMetadata summarizes resolved canonical IDs, artifact namespaces, and authorized recipes.
type ProviderMetadata struct {
	CanonicalIDs      map[string]string
	Namespaces        map[string]string
	AuthorizedRecipes map[string][]string
}

// ResolveProviderMetadata maps aliases to canonical connection IDs alongside configured namespaces and recipes.
func (c Config) ResolveProviderMetadata() (ProviderMetadata, error) {
	meta := ProviderMetadata{
		CanonicalIDs:      make(map[string]string, len(c.Providers)),
		Namespaces:        make(map[string]string, len(c.Providers)),
		AuthorizedRecipes: make(map[string][]string, len(c.Providers)),
	}
	for name := range c.Providers {
		resolvedName := name
		visited := map[string]bool{name: true}
		entry := c.Providers[name]
		for entry.AliasOf != "" {
			if visited[entry.AliasOf] {
				return ProviderMetadata{}, fmt.Errorf("provider %q has a cyclic alias chain", name)
			}
			visited[entry.AliasOf] = true
			next, ok := c.Providers[entry.AliasOf]
			if !ok {
				return ProviderMetadata{}, fmt.Errorf("provider %q aliases unknown provider %q", name, entry.AliasOf)
			}
			resolvedName = entry.AliasOf
			entry = next
		}
		meta.CanonicalIDs[name] = resolvedName
		ns := strings.TrimSpace(entry.Namespace)
		if ns == "" {
			ns = resolvedName
		}
		meta.Namespaces[resolvedName] = ns
		if len(entry.AuthorizedRecipes) > 0 {
			meta.AuthorizedRecipes[resolvedName] = append([]string(nil), entry.AuthorizedRecipes...)
		}
	}
	return meta, nil
}

// ResolveProviders resolves connection aliases and mounted provider tokens.
func (c Config) ResolveProviders() (map[string]remote.Connection, map[string]string, error) {
	connections := make(map[string]remote.Connection, len(c.Providers))
	tokens := make(map[string]string, len(c.Providers))
	for name := range c.Providers {
		resolvedName := name
		visited := map[string]bool{name: true}
		entry := c.Providers[name]
		for entry.AliasOf != "" {
			if visited[entry.AliasOf] {
				return nil, nil, fmt.Errorf("provider %q has a cyclic alias chain", name)
			}
			visited[entry.AliasOf] = true
			next, ok := c.Providers[entry.AliasOf]
			if !ok {
				return nil, nil, fmt.Errorf("provider %q aliases unknown provider %q", name, entry.AliasOf)
			}
			resolvedName = entry.AliasOf
			entry = next
		}
		if entry.Endpoint == "" && resolvedName == "reference" && c.Profile == ProfileLocal {
			continue
		}
		if entry.Endpoint == "" {
			return nil, nil, fmt.Errorf("provider %q requires an endpoint", name)
		}
		if err := validateProviderURL(entry.Endpoint, entry.AllowLoopbackHTTP); err != nil {
			return nil, nil, fmt.Errorf("provider %q: %w", name, err)
		}
		if strings.TrimSpace(entry.Audience) == "" {
			return nil, nil, fmt.Errorf("provider %q requires a token audience", name)
		}
		for _, op := range []string{"fit", "mean", "sample", "scale"} {
			if strings.TrimSpace(entry.Scopes[op]) == "" {
				return nil, nil, fmt.Errorf("provider %q is missing scope for operation %q", name, op)
			}
		}
		tok, err := ResolveSecret(entry.Token, entry.TokenSecretFile)
		if err != nil {
			return nil, nil, fmt.Errorf("provider %q: %w", name, err)
		}
		connections[name] = remote.Connection{
			Endpoint:          entry.Endpoint,
			Audience:          entry.Audience,
			Scopes:            entry.Scopes,
			AllowLoopbackHTTP: entry.AllowLoopbackHTTP,
		}
		if tok != "" {
			tokens[name] = tok
		}
	}
	return connections, tokens, nil
}

func validateProviderURL(raw string, allowLoopback bool) error {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("invalid endpoint %q", raw)
	}
	if u.Scheme != "https" && !(allowLoopback && u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()) {
		return fmt.Errorf("endpoint %q requires HTTPS or explicit loopback HTTP", raw)
	}
	return nil
}

func validateListenAddress(addr string, allowNonLoopback bool) error {
	if allowNonLoopback {
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return fmt.Errorf("invalid listen address %q: expected host:port", addr)
		}
		return nil
	}
	ap, err := netip.ParseAddrPort(addr)
	if err != nil || !ap.Addr().IsLoopback() {
		return fmt.Errorf("listen address %q must be a numeric loopback host and port", addr)
	}
	return nil
}

// Validate checks startup invariants for the requested runtime role.
func (c Config) Validate(role Role) error {
	if c.Version != Version {
		return fmt.Errorf("unsupported config version %q (expected %q)", c.Version, Version)
	}
	if c.Profile != ProfileLocal && c.Profile != ProfileHosted {
		return fmt.Errorf("unsupported profile %q (expected %q or %q)", c.Profile, ProfileLocal, ProfileHosted)
	}
	if c.Worker.Concurrency < 1 || c.Worker.Concurrency > 16 || c.Worker.ReplicateWorkers < 1 || c.Worker.ReplicateWorkers > 16 {
		return fmt.Errorf("job and replicate worker counts must be between 1 and 16")
	}
	if c.Worker.PerConnectionLimit < 0 || c.Worker.PerConnectionLimit > 64 {
		return fmt.Errorf("perConnectionLimit must be between 0 and 64")
	}
	if c.Worker.MaxRetries < 0 || c.Worker.MaxRetries > 20 {
		return fmt.Errorf("maxRetries must be between 0 and 20")
	}
	if c.Listen.ReadHeaderTimeoutSec < 0 || c.Listen.ShutdownTimeoutSec < 0 ||
		c.Worker.LeaseTTLSec < 0 || c.Worker.HeartbeatMs < 0 || c.Worker.PollIntervalMs < 0 || c.Worker.DrainTimeoutSec < 0 ||
		c.Worker.RetryBaseDelayMs < 0 || c.Worker.RetryMaxDelayMs < 0 {
		return fmt.Errorf("timeout settings cannot be negative")
	}
	if c.Worker.RetryMaxDelayMs > 0 && c.Worker.RetryBaseDelayMs > c.Worker.RetryMaxDelayMs {
		return fmt.Errorf("retryMaxDelayMs must be >= retryBaseDelayMs")
	}
	if err := c.OriginPolicy().Validate(); err != nil {
		return err
	}
	connections, _, err := c.ResolveProviders()
	if err != nil {
		return err
	}

	if role == RoleLocal || role == RoleAPI || role == RoleReferenceProvider {
		if err := validateListenAddress(c.Listen.Address, c.Listen.AllowNonLoopback); err != nil {
			return err
		}
	}

	if c.Profile == ProfileHosted {
		if c.Identity.Mode == "local" || c.Identity.LocalOwner != "" {
			return fmt.Errorf("hosted profile forbids local embedded owner identity")
		}
	}

	switch role {
	case RoleLocal:
		if strings.TrimSpace(c.Database.LocalStateDir) == "" || strings.TrimSpace(c.Storage.LocalDir) == "" {
			return fmt.Errorf("local role requires database localStateDir and storage localDir")
		}
		if strings.TrimSpace(c.Identity.LocalOwner) == "" {
			return fmt.Errorf("local role requires an identity localOwner")
		}
	case RoleAPI:
		if c.Profile == ProfileLocal {
			if strings.TrimSpace(c.Database.LocalStateDir) == "" {
				return fmt.Errorf("api role in local profile requires database.localStateDir")
			}
			if strings.TrimSpace(c.Identity.LocalOwner) == "" {
				return fmt.Errorf("api role in local profile requires identity.localOwner")
			}
		} else {
			if err := c.validateHostedDB(); err != nil {
				return err
			}
			if err := c.validateHostedStorage(); err != nil {
				return err
			}
			if c.Identity.Mode != "oidc" || strings.TrimSpace(c.Identity.IssuerURL) == "" || strings.TrimSpace(c.Identity.ClientID) == "" {
				return fmt.Errorf("hosted api requires identity.mode=\"oidc\", issuerUrl, and clientId")
			}
			if strings.TrimSpace(c.Identity.SessionSecretFile) == "" {
				return fmt.Errorf("hosted api requires identity.sessionSecretFile")
			}
			pub, err := url.Parse(c.Web.PublicOrigin)
			if err != nil || pub.Scheme != "https" || pub.Host == "" {
				return fmt.Errorf("hosted api requires an HTTPS web.publicOrigin")
			}
			if len(connections) == 0 {
				return fmt.Errorf("hosted api requires at least one configured provider connection")
			}
		}
	case RoleWorker:
		if c.Profile == ProfileLocal {
			if strings.TrimSpace(c.Database.LocalStateDir) == "" {
				return fmt.Errorf("worker role in local profile requires database.localStateDir")
			}
		} else {
			if err := c.validateHostedDB(); err != nil {
				return err
			}
			if err := c.validateHostedStorage(); err != nil {
				return err
			}
			if len(connections) == 0 {
				return fmt.Errorf("hosted worker requires at least one configured provider connection")
			}
		}
	case RoleMigrate:
		if c.Profile == ProfileLocal {
			if strings.TrimSpace(c.Database.LocalStateDir) == "" {
				return fmt.Errorf("migrate role in local profile requires database.localStateDir")
			}
		} else if err := c.validateHostedDB(); err != nil {
			return err
		}
	case RoleImport:
		if c.Profile == ProfileLocal {
			if strings.TrimSpace(c.Database.LocalStateDir) == "" {
				return fmt.Errorf("import role in local profile requires database.localStateDir")
			}
		} else {
			if err := c.validateHostedDB(); err != nil {
				return err
			}
			if err := c.validateHostedStorage(); err != nil {
				return err
			}
		}
	case RoleReferenceProvider:
		if strings.TrimSpace(c.Storage.LocalDir) == "" && strings.TrimSpace(c.Storage.Bucket) == "" {
			return fmt.Errorf("reference-provider requires storage.localDir or storage.bucket")
		}
		if c.Identity.Mode == "oidc" {
			if strings.TrimSpace(c.Identity.IssuerURL) == "" {
				return fmt.Errorf("reference-provider in oidc mode requires identity.issuerUrl")
			}
			break
		}
		tok, err := ResolveSecret(c.Providers["reference"].Token, c.Providers["reference"].TokenSecretFile)
		if err != nil {
			return err
		}
		if tok == "" {
			return fmt.Errorf("reference-provider requires a provider token (CADTS_PROVIDER_TOKEN or providers.reference.tokenSecretFile)")
		}
	default:
		return fmt.Errorf("unknown runtime role %q", role)
	}
	return nil
}

func (c Config) validateHostedDB() error {
	if c.Database.Driver == "" || c.Database.Driver == "local" {
		return fmt.Errorf("hosted profile requires a non-local database driver")
	}
	if strings.TrimSpace(c.Database.DSN) == "" && strings.TrimSpace(c.Database.DSNSecretFile) == "" {
		return fmt.Errorf("hosted profile requires database.dsn or database.dsnSecretFile")
	}
	return nil
}

func (c Config) validateHostedStorage() error {
	if c.Storage.Driver == "" || c.Storage.Driver == "local" || strings.TrimSpace(c.Storage.Bucket) == "" {
		return fmt.Errorf("hosted profile requires a non-local storage driver and bucket")
	}
	return nil
}
