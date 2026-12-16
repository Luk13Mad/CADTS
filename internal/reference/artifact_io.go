package reference

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Luk13Mad/cadts/internal/model"
)

type importArtifactRequest struct {
	Caller   model.Caller    `json:"Caller"`
	Handle   model.FitHandle `json:"Handle"`
	Artifact json.RawMessage `json:"Artifact"`
}

// ExportArtifact reads and validates one locally stored reference fit artifact.
func ExportArtifact(dir, projectID string, handle model.FitHandle) ([]byte, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("%w: artifact directory is required", model.ErrInvalidInput)
	}
	name, err := Provider{Directory: dir}.artifactKey(model.Caller{ProjectID: projectID, UserID: "export"}, handle)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return nil, err
	}
	if _, err := decodeArtifact(raw); err != nil {
		return nil, fmt.Errorf("artifact %s: %w", handle.ID, err)
	}
	return raw, nil
}

func decodeArtifact(raw []byte) (artifact, error) {
	var fit artifact
	if err := json.Unmarshal(raw, &fit); err != nil {
		return artifact{}, fmt.Errorf("%w: invalid artifact JSON: %v", model.ErrInvalidInput, err)
	}
	if fit.RequestDigest == "" || len(fit.Responses) == 0 {
		return artifact{}, fmt.Errorf("%w: incomplete reference fit artifact", model.ErrInvalidInput)
	}
	return fit, nil
}

// ImportArtifact writes a serialized reference fit artifact into p under
// (caller.ProjectID, handle.ConnectionID, handle.ID), enforcing RequestDigest idempotency.
func (p Provider) ImportArtifact(ctx context.Context, caller model.Caller, handle model.FitHandle, raw []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fit, err := decodeArtifact(raw)
	if err != nil {
		return err
	}
	return p.write(ctx, caller, handle, fit)
}

// ImportHandler exposes POST /v1/import-artifact for migrating local reference fit files.
func ImportHandler(p Provider, authorize func(*http.Request, model.Caller) bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req importArtifactRequest
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<20))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&req); err != nil {
			http.Error(w, "invalid import request: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			http.Error(w, "unexpected trailing data in import request", http.StatusBadRequest)
			return
		}
		if req.Caller.ProjectID == "" || req.Caller.UserID == "" || authorize == nil || !authorize(r, req.Caller) {
			http.Error(w, "provider credentials rejected", http.StatusUnauthorized)
			return
		}
		if err := p.ImportArtifact(r.Context(), req.Caller, req.Handle, req.Artifact); err != nil {
			switch {
			case errors.Is(err, model.ErrConflict):
				http.Error(w, err.Error(), http.StatusConflict)
			case errors.Is(err, model.ErrInvalidInput):
				http.Error(w, err.Error(), http.StatusUnprocessableEntity)
			default:
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}

// ImportArtifactHTTP pushes an exported reference artifact to a remote reference provider.
func ImportArtifactHTTP(ctx context.Context, client *http.Client, endpoint, token string, caller model.Caller, handle model.FitHandle, raw []byte) error {
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	body, err := json.Marshal(importArtifactRequest{
		Caller:   caller,
		Handle:   handle,
		Artifact: json.RawMessage(raw),
	})
	if err != nil {
		return err
	}
	url := strings.TrimRight(endpoint, "/") + "/v1/import-artifact"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK, http.StatusNoContent:
		return nil
	case http.StatusConflict:
		return fmt.Errorf("%w: %s", model.ErrConflict, strings.TrimSpace(string(msg)))
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return fmt.Errorf("%w: %s", model.ErrInvalidInput, strings.TrimSpace(string(msg)))
	default:
		return fmt.Errorf("import artifact %s: status %d: %s", handle.ID, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
}
