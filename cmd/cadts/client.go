package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

func runClient(ctx context.Context, args []string, getenv func(string) string, out io.Writer) error {
	if out == nil {
		out = os.Stdout
	}
	if getenv == nil {
		getenv = os.Getenv
	}
	fs := flag.NewFlagSet("client", flag.ContinueOnError)
	baseURL := fs.String("base-url", strings.TrimSpace(getenv("CADTS_BASE_URL")), "CADTS API base URL (default CADTS_BASE_URL or http://127.0.0.1:8080)")
	token := fs.String("token", strings.TrimSpace(getenv("CADTS_TOKEN")), "OIDC Bearer token (default CADTS_TOKEN)")
	projectID := fs.String("project", "", "project ID")
	twinID := fs.String("twin", "", "twin ID")
	jobID := fs.String("job", "", "job ID")
	name := fs.String("name", "", "resource name (for projects)")
	file := fs.String("file", "", "path to JSON request payload")
	idempKey := fs.String("idempotency-key", "", "optional Idempotency-Key header for job submission")
	interval := fs.Duration("interval", 500*time.Millisecond, "polling interval for client wait")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) == 0 {
		return fmt.Errorf("client subcommand required (session, catalog, openapi, llms, projects, project, compile, train, predict, job, wait)")
	}
	if *baseURL == "" {
		*baseURL = "http://127.0.0.1:8080"
	}
	base := strings.TrimRight(*baseURL, "/")
	cmd := rest[0]
	client := &http.Client{Timeout: 30 * time.Second}

	switch cmd {
	case "session":
		return clientRequest(ctx, client, http.MethodGet, base+"/api/v1/session", *token, "", nil, out)
	case "catalog":
		return clientRequest(ctx, client, http.MethodGet, base+"/api/v1/catalog", *token, "", nil, out)
	case "openapi":
		return clientRequest(ctx, client, http.MethodGet, base+"/openapi.json", *token, "", nil, out)
	case "llms":
		return clientRequest(ctx, client, http.MethodGet, base+"/llms.txt", *token, "", nil, out)
	case "projects":
		if *name == "" {
			return fmt.Errorf("client projects requires -name")
		}
		payload, _ := json.Marshal(map[string]string{"Name": *name})
		return clientRequest(ctx, client, http.MethodPost, base+"/api/v1/projects", *token, "", payload, out)
	case "project":
		if *projectID == "" {
			return fmt.Errorf("client project requires -project")
		}
		return clientRequest(ctx, client, http.MethodGet, base+"/api/v1/projects/"+url.PathEscape(*projectID), *token, "", nil, out)
	case "compile":
		if *projectID == "" || *file == "" {
			return fmt.Errorf("client compile requires -project and -file")
		}
		payload, err := os.ReadFile(*file)
		if err != nil {
			return err
		}
		return clientRequest(ctx, client, http.MethodPost, base+"/api/v1/projects/"+url.PathEscape(*projectID)+"/compile", *token, "", payload, out)
	case "train":
		if *projectID == "" || *twinID == "" || *file == "" {
			return fmt.Errorf("client train requires -project, -twin, and -file")
		}
		payload, err := os.ReadFile(*file)
		if err != nil {
			return err
		}
		target := base + "/api/v1/projects/" + url.PathEscape(*projectID) + "/twins/" + url.PathEscape(*twinID) + "/train"
		return clientRequest(ctx, client, http.MethodPost, target, *token, *idempKey, payload, out)
	case "predict":
		if *projectID == "" || *twinID == "" || *file == "" {
			return fmt.Errorf("client predict requires -project, -twin, and -file")
		}
		payload, err := os.ReadFile(*file)
		if err != nil {
			return err
		}
		target := base + "/api/v1/projects/" + url.PathEscape(*projectID) + "/twins/" + url.PathEscape(*twinID) + "/predict"
		return clientRequest(ctx, client, http.MethodPost, target, *token, *idempKey, payload, out)
	case "job":
		if *projectID == "" || *jobID == "" {
			return fmt.Errorf("client job requires -project and -job")
		}
		target := base + "/api/v1/projects/" + url.PathEscape(*projectID) + "/jobs/" + url.PathEscape(*jobID)
		return clientRequest(ctx, client, http.MethodGet, target, *token, "", nil, out)
	case "wait":
		if *projectID == "" || *jobID == "" {
			return fmt.Errorf("client wait requires -project and -job")
		}
		return clientWaitJob(ctx, client, base, *token, *projectID, *jobID, *interval, out)
	default:
		return fmt.Errorf("unknown client action %q", cmd)
	}
}

func clientRequest(ctx context.Context, client *http.Client, method, target, token, idempKey string, body []byte, out io.Writer) error {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bodyReader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if idempKey != "" {
		req.Header.Set("Idempotency-Key", idempKey)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	raw, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		return readErr
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("%s %s failed (%d): %s", method, target, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	_, _ = out.Write(raw)
	if len(raw) > 0 && raw[len(raw)-1] != '\n' {
		_, _ = out.Write([]byte{'\n'})
	}
	return nil
}

func clientWaitJob(ctx context.Context, client *http.Client, base, token, projectID, jobID string, interval time.Duration, out io.Writer) error {
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	target := base + "/api/v1/projects/" + url.PathEscape(projectID) + "/jobs/" + url.PathEscape(jobID)
	for {
		var buf bytes.Buffer
		if err := clientRequest(ctx, client, http.MethodGet, target, token, "", nil, &buf); err != nil {
			return err
		}
		var view struct {
			Status string `json:"Status"`
			Error  string `json:"Error"`
		}
		if err := json.Unmarshal(buf.Bytes(), &view); err != nil {
			return fmt.Errorf("decode job status: %w", err)
		}
		switch view.Status {
		case "succeeded":
			_, _ = out.Write(buf.Bytes())
			return nil
		case "failed", "canceled", "awaiting_authorization":
			_, _ = out.Write(buf.Bytes())
			return fmt.Errorf("job %s ended in status %s: %s", jobID, view.Status, view.Error)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}
