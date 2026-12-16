package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Luk13Mad/cadts/internal/reference"
)

// S3ArtifactStore adapts S3Store as a shared reference.ArtifactStore so stateless
// reference-provider replicas can serve Mean, SampleObserved, and ResidualScales
// for fits created by any replica.
type S3ArtifactStore struct {
	store  *S3Store
	prefix string
}

var _ reference.ArtifactStore = (*S3ArtifactStore)(nil)

// NewS3ArtifactStore returns a reference.ArtifactStore backed by store under
// prefix (defaulting to "reference-artifacts").
func NewS3ArtifactStore(store *S3Store, prefix string) (*S3ArtifactStore, error) {
	if store == nil {
		return nil, fmt.Errorf("s3 store is required")
	}
	prefix = strings.Trim(strings.TrimSpace(prefix), "/")
	if prefix == "" {
		prefix = "reference-artifacts"
	}
	return &S3ArtifactStore{store: store, prefix: prefix}, nil
}

func (a *S3ArtifactStore) objectKey(key string) (string, error) {
	clean := strings.TrimLeft(strings.TrimSpace(key), "/")
	if clean == "" || strings.Contains(clean, "..") {
		return "", fmt.Errorf("invalid artifact key %q", key)
	}
	return a.store.fullKey(a.prefix + "/" + clean), nil
}

func (a *S3ArtifactStore) Get(ctx context.Context, key string) ([]byte, error) {
	objKey, err := a.objectKey(key)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.store.buildURL(objKey, nil), nil)
	if err != nil {
		return nil, err
	}
	a.store.signRequest(req, emptyPayloadSHA256, time.Now().UTC())

	resp, err := a.store.client.Do(req)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: artifact %s", fs.ErrNotExist, key)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("s3 artifact get %s: status %d", key, resp.StatusCode)
	}
	if readErr != nil {
		return nil, readErr
	}
	return data, nil
}

func (a *S3ArtifactStore) PutIfAbsent(ctx context.Context, key string, data []byte) ([]byte, bool, error) {
	objKey, err := a.objectKey(key)
	if err != nil {
		return nil, false, err
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, a.store.buildURL(objKey, nil), bytes.NewReader(data))
	if err != nil {
		return nil, false, err
	}
	req.ContentLength = int64(len(data))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-None-Match", "*")
	a.store.signRequest(req, digest, time.Now().UTC())

	resp, err := a.store.client.Do(req)
	if err != nil {
		return nil, false, err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		return nil, true, nil
	case http.StatusPreconditionFailed, http.StatusConflict:
		existing, err := a.Get(ctx, key)
		if err != nil {
			return nil, false, err
		}
		return existing, false, nil
	default:
		return nil, false, fmt.Errorf("s3 artifact put %s: status %d: %s", key, resp.StatusCode, strings.TrimSpace(string(body)))
	}
}

// Ping verifies S3 bucket reachability and credentials with a bounded
// single-key ListObjectsV2 request.
func (s *S3Store) Ping(ctx context.Context) error {
	return s.pingPrefix(ctx, s.prefix)
}

func (s *S3Store) pingPrefix(ctx context.Context, prefix string) error {
	if s == nil {
		return fmt.Errorf("s3 store is nil")
	}
	q := url.Values{}
	q.Set("list-type", "2")
	q.Set("max-keys", "1")
	if trimmed := strings.Trim(strings.TrimSpace(prefix), "/"); trimmed != "" {
		q.Set("prefix", trimmed+"/")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.buildURL("", q), nil)
	if err != nil {
		return err
	}
	s.signRequest(req, emptyPayloadSHA256, time.Now().UTC())
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("s3 ping: status %d", resp.StatusCode)
	}
	return nil
}

func (a *S3ArtifactStore) Ping(ctx context.Context) error {
	if a == nil || a.store == nil {
		return fmt.Errorf("s3 artifact store is nil")
	}
	return a.store.pingPrefix(ctx, a.store.fullKey(a.prefix))
}
