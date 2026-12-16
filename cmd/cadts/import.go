package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/Luk13Mad/cadts/internal/config"
	"github.com/Luk13Mad/cadts/internal/workbench"
)

func runImport(ctx context.Context, args []string, getenv func(string) string, stdout io.Writer) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	fs := flag.NewFlagSet("import", flag.ContinueOnError)
	cfg, err := config.Load("", getenv)
	if err != nil {
		return err
	}
	common := registerCommonFlags(fs, cfg)
	sourceDir := fs.String("source", "", "stopped local workspace root directory containing state/ and fits/")
	sourceProject := fs.String("source-project", "local", "source project ID in the local workspace")
	targetProject := fs.String("target-project", "", "existing destination project ID")
	userMapRaw := fs.String("user-map", "", "JSON file path, JSON object, or comma-separated old=new user mappings")
	connMapRaw := fs.String("connection-map", "", "JSON file path, JSON object, or comma-separated old=new connection mappings")
	skipActive := fs.Bool("skip-active-jobs", false, "skip unresolved active local jobs instead of aborting cutover")
	dryRun := fs.Bool("dry-run", false, "validate mappings, data integrity, and artifacts without writing")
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
	if err := cfg.Validate(config.RoleImport); err != nil {
		return err
	}

	userMap, err := parseKeyValueMap(*userMapRaw)
	if err != nil {
		return fmt.Errorf("parse -user-map: %w", err)
	}
	connMap, err := parseKeyValueMap(*connMapRaw)
	if err != nil {
		return fmt.Errorf("parse -connection-map: %w", err)
	}

	connections, tokens, err := cfg.ResolveProviders()
	if err != nil {
		return err
	}

	var targetRepo workbench.ImportRepository
	var targetPayloads workbench.PayloadStore
	if cfg.Profile == config.ProfileHosted {
		pgRepo, s3Store, db, err := openHostedDeps(ctx, cfg, getenv)
		if err != nil {
			return err
		}
		defer db.Close()
		targetRepo = pgRepo
		targetPayloads = s3Store
	} else {
		store, err := workbench.OpenStore(cfg.Database.LocalStateDir)
		if err != nil {
			return err
		}
		defer store.Close()
		targetRepo = store
		targetPayloads = workbench.NewLocalPayloadStore(filepath.Join(cfg.Database.LocalStateDir, "payloads"))
	}

	var artifacts workbench.ArtifactImporter
	if len(connections) > 0 {
		artifacts = workbench.RemoteArtifactImporter{
			Connections: connections,
			Tokens:      tokens,
			Backend:     buildTransport(connections, tokens, nil),
		}
	}

	report, importErr := workbench.ImportLocalWorkspace(ctx, workbench.ImportOptions{
		SourceDir:            *sourceDir,
		SourceProjectID:      *sourceProject,
		TargetProjectID:      *targetProject,
		UserMap:              userMap,
		ConnectionMap:        connMap,
		AvailableConnections: connEnabledMap(connections),
		SkipActiveJobs:       *skipActive,
		DryRun:               *dryRun,
		TargetRepo:           targetRepo,
		TargetPayloads:       targetPayloads,
		Artifacts:            artifacts,
	})
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(report)
	return importErr
}

func parseKeyValueMap(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return map[string]string{}, nil
	}
	if strings.HasPrefix(trimmed, "{") {
		out := map[string]string{}
		if err := json.Unmarshal([]byte(trimmed), &out); err != nil {
			return nil, err
		}
		return out, nil
	}
	if !strings.Contains(trimmed, "=") {
		data, err := os.ReadFile(trimmed)
		if err != nil {
			return nil, err
		}
		out := map[string]string{}
		if err := json.Unmarshal(data, &out); err != nil {
			return nil, err
		}
		return out, nil
	}
	out := make(map[string]string)
	for _, entry := range strings.Split(trimmed, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		k, v, ok := strings.Cut(entry, "=")
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if !ok || k == "" || v == "" {
			return nil, fmt.Errorf("expected key=value pair, got %q", entry)
		}
		out[k] = v
	}
	return out, nil
}
