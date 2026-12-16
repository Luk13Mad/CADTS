package main

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/Luk13Mad/cadts/internal/config"
	"github.com/Luk13Mad/cadts/internal/postgres"
	"github.com/Luk13Mad/cadts/internal/storage"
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
