package main

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/Luk13Mad/cadts/internal/auth"
	"github.com/Luk13Mad/cadts/internal/config"
	"github.com/Luk13Mad/cadts/internal/postgres"
	"github.com/Luk13Mad/cadts/internal/reference"
	"github.com/Luk13Mad/cadts/internal/remote"
	"github.com/Luk13Mad/cadts/internal/storage"
	"github.com/Luk13Mad/cadts/internal/telemetry"
)

func openPostgresDB(ctx context.Context, cfg config.Config) (*sql.DB, error) {
	if cfg.Database.Driver != "postgres" && cfg.Database.Driver != "pgx" {
		return nil, fmt.Errorf("unsupported database driver %q (expected \"postgres\")", cfg.Database.Driver)
	}
	dsn, err := config.ResolveSecret(cfg.Database.DSN, cfg.Database.DSNSecretFile)
	if err != nil {
		return nil, fmt.Errorf("resolve database DSN: %w", err)
	}
	return postgres.Open(ctx, dsn)
}

func openS3Store(cfg config.Config, getenv func(string) string) (*storage.S3Store, error) {
	if !strings.EqualFold(cfg.Storage.Driver, "s3") {
		return nil, fmt.Errorf("unsupported storage driver %q (expected \"s3\")", cfg.Storage.Driver)
	}
	accessKey, secretKey, sessionToken, err := storage.LoadS3Credentials(cfg.Storage.CredentialsSecretFile, getenv)
	if err != nil {
		return nil, err
	}
	return storage.NewS3Store(storage.S3Config{
		Endpoint:        cfg.Storage.Endpoint,
		Region:          cfg.Storage.Region,
		Bucket:          cfg.Storage.Bucket,
		Prefix:          cfg.Storage.Prefix,
		AccessKeyID:     accessKey,
		SecretAccessKey: secretKey,
		SessionToken:    sessionToken,
		ForcePathStyle:  cfg.Storage.ForcePathStyle,
	})
}

func openHostedDeps(ctx context.Context, cfg config.Config, getenv func(string) string) (*postgres.Repository, *storage.S3Store, *sql.DB, error) {
	db, err := openPostgresDB(ctx, cfg)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := postgres.CheckSchema(ctx, db); err != nil {
		_ = db.Close()
		return nil, nil, nil, err
	}
	s3Store, err := openS3Store(cfg, getenv)
	if err != nil {
		_ = db.Close()
		return nil, nil, nil, err
	}
	repo, err := postgres.NewRepository(db, s3Store)
	if err != nil {
		_ = db.Close()
		return nil, nil, nil, err
	}
	return repo, s3Store, db, nil
}

func openHostedAuth(cfg config.Config, db *sql.DB) (*postgres.AuthStore, string, error) {
	grantSecretPath := cfg.Identity.GrantSecretFile
	if grantSecretPath == "" {
		grantSecretPath = cfg.Identity.SessionSecretFile
	}
	secret, err := config.ResolveSecret("", grantSecretPath)
	if err != nil {
		return nil, "", fmt.Errorf("resolve grant/session secret: %w", err)
	}
	box, err := auth.NewSecretBox(secret)
	if err != nil {
		return nil, "", fmt.Errorf("init grant SecretBox: %w", err)
	}
	authStore, err := postgres.NewAuthStore(db, box)
	if err != nil {
		return nil, "", err
	}
	clientSecret, err := config.ResolveSecret(cfg.Identity.ClientSecret, cfg.Identity.ClientSecretFile)
	if err != nil {
		return nil, "", fmt.Errorf("resolve OIDC client secret: %w", err)
	}
	return authStore, clientSecret, nil
}

func buildHostedAuthenticator(cfg config.Config, authStore *postgres.AuthStore, clientSecret string) (*auth.OIDCAuthenticator, error) {
	return auth.NewOIDCAuthenticator(auth.OIDCConfig{
		IssuerURL:         cfg.Identity.IssuerURL,
		ClientID:          cfg.Identity.ClientID,
		ClientSecret:      clientSecret,
		RedirectURL:       cfg.Identity.RedirectURL,
		PublicOrigin:      cfg.Web.PublicOrigin,
		APIAudience:       cfg.Identity.Audience,
		TokenEndpoint:     cfg.Identity.TokenEndpoint,
		AllowRefresh:      cfg.Identity.AllowRefresh,
		AllowLoopbackHTTP: cfg.Identity.AllowLoopbackHTTP,
		Sessions:          authStore,
		Grants:            authStore,
		Identities:        authStore,
	})
}

func openReferenceArtifactStore(cfg config.Config, getenv func(string) string) (reference.ArtifactStore, error) {
	s3Store, err := openS3Store(cfg, getenv)
	if err != nil {
		return nil, err
	}
	return storage.NewS3ArtifactStore(s3Store, "reference-artifacts")
}

func buildHostedTransport(cfg config.Config, connections map[string]remote.Connection, authStore *postgres.AuthStore, clientSecret string, rec *telemetry.Recorder) remote.Transport {
	jwks := &auth.JWKSClient{
		IssuerURL:         cfg.Identity.IssuerURL,
		AllowLoopbackHTTP: cfg.Identity.AllowLoopbackHTTP,
	}
	return remote.Transport{
		Connections: connections,
		Telemetry:   rec,
		Credentials: remote.TokenExchange{
			Endpoint:          cfg.Identity.TokenEndpoint,
			ClientID:          cfg.Identity.ClientID,
			ClientSecret:      clientSecret,
			AllowLoopbackHTTP: cfg.Identity.AllowLoopbackHTTP,
			Grant: auth.GrantSource(
				authStore,
				jwks,
				nil,
				cfg.Identity.IssuerURL,
				cfg.Identity.ClientID,
				clientSecret,
				cfg.Identity.TokenEndpoint,
				nil,
			),
		},
	}
}
