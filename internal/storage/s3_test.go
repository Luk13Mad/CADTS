package storage

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/reference"
	"github.com/Luk13Mad/cadts/internal/workbench"
)

type mockS3Object struct {
	data    []byte
	modTime time.Time
}

type mockS3Server struct {
	mu          sync.Mutex
	objects     map[string]mockS3Object
	maxListKeys int
	corruptKey  string
	lastPutIfNM string
}

type s3RoundTripper func(*http.Request) (*http.Response, error)

func (f s3RoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func newMockS3Client(bucket string) (string, *http.Client, *mockS3Server) {
	m := &mockS3Server{
		objects:     make(map[string]mockS3Object),
		maxListKeys: 2,
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 ") || r.Header.Get("x-amz-date") == "" || r.Header.Get("x-amz-content-sha256") == "" {
			http.Error(w, "missing SigV4 headers", http.StatusForbidden)
			return
		}
		prefix := "/" + bucket
		if !strings.HasPrefix(r.URL.Path, prefix) {
			http.NotFound(w, r)
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, prefix)
		key := strings.TrimPrefix(rest, "/")

		if r.Method == http.MethodGet && key == "" && r.URL.Query().Get("list-type") == "2" {
			filter := r.URL.Query().Get("prefix")
			token := r.URL.Query().Get("continuation-token")
			offset := 0
			if token != "" {
				offset, _ = strconv.Atoi(token)
			}
			m.mu.Lock()
			type item struct {
				key string
				obj mockS3Object
			}
			var items []item
			for k, v := range m.objects {
				if filter == "" || strings.HasPrefix(k, filter) {
					items = append(items, item{k, v})
				}
			}
			m.mu.Unlock()
			slices.SortFunc(items, func(a, b item) int { return cmp.Compare(a.key, b.key) })
			if offset > len(items) {
				offset = len(items)
			}
			end := min(offset+m.maxListKeys, len(items))
			var result listBucketResult
			if end < len(items) {
				result.IsTruncated = true
				result.NextContinuationToken = strconv.Itoa(end)
			}
			for _, it := range items[offset:end] {
				result.Contents = append(result.Contents, struct {
					Key          string `xml:"Key"`
					Size         int64  `xml:"Size"`
					LastModified string `xml:"LastModified"`
				}{
					Key:          it.key,
					Size:         int64(len(it.obj.data)),
					LastModified: it.obj.modTime.UTC().Format(time.RFC3339),
				})
			}
			w.Header().Set("Content-Type", "application/xml")
			_ = xml.NewEncoder(w).Encode(result)
			return
		}

		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			sum := sha256.Sum256(body)
			if hex.EncodeToString(sum[:]) != r.Header.Get("x-amz-content-sha256") {
				http.Error(w, "payload sha256 mismatch", http.StatusBadRequest)
				return
			}
			m.mu.Lock()
			defer m.mu.Unlock()
			m.lastPutIfNM = r.Header.Get("If-None-Match")
			if r.Header.Get("If-None-Match") == "*" {
				if _, exists := m.objects[key]; exists {
					http.Error(w, "already exists", http.StatusPreconditionFailed)
					return
				}
			}
			m.objects[key] = mockS3Object{data: body, modTime: time.Now().UTC()}
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			m.mu.Lock()
			obj, exists := m.objects[key]
			corrupt := m.corruptKey == key
			m.mu.Unlock()
			if !exists {
				http.NotFound(w, r)
				return
			}
			data := obj.data
			if corrupt {
				data = []byte(`{"tampered":true}`)
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodDelete:
			m.mu.Lock()
			delete(m.objects, key)
			m.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "unsupported method", http.StatusMethodNotAllowed)
		}
	})
	client := &http.Client{Transport: s3RoundTripper(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w.Result(), nil
	})}
	return "https://s3.local.test", client, m
}

func TestS3StoreContractAndCleanup(t *testing.T) {
	endpoint, client, mock := newMockS3Client("cadts-test")

	store, err := NewS3Store(S3Config{
		Endpoint:        endpoint,
		Region:          "eu-central-1",
		Bucket:          "cadts-test",
		AccessKeyID:     "AKIA_TEST",
		SecretAccessKey: "SECRET_TEST",
		SessionToken:    "SESSION_TEST",
		ForcePathStyle:  true,
		Client:          client,
	})
	if err != nil {
		t.Fatal(err)
	}

	workbench.VerifyPayloadStoreContract(t, store)
	if mock.lastPutIfNM != "*" {
		t.Fatalf("expected conditional create header If-None-Match=*, got %q", mock.lastPutIfNM)
	}

	ctx := t.Context()
	keepRef, err := store.Put(ctx, "proj-a", "dataset", "d1", []byte(`{"keep":1}`))
	if err != nil {
		t.Fatal(err)
	}
	recentRef, err := store.Put(ctx, "proj-a", "dataset", "d2", []byte(`{"recent":2}`))
	if err != nil {
		t.Fatal(err)
	}
	oldRef, err := store.Put(ctx, "proj-a", "result", "r1", []byte(`{"orphan":3}`))
	if err != nil {
		t.Fatal(err)
	}

	// Tampered server bytes are rejected via SHA-256 verification.
	mock.mu.Lock()
	mock.corruptKey = keepRef.Key
	mock.mu.Unlock()
	if _, err := store.Get(ctx, keepRef); err == nil {
		t.Fatal("expected checksum error when S3 returns corrupted bytes")
	}
	mock.mu.Lock()
	mock.corruptKey = ""
	now := time.Now().UTC()
	mock.objects[oldRef.Key] = mockS3Object{data: mock.objects[oldRef.Key].data, modTime: now.Add(-2 * time.Hour)}
	mock.objects[recentRef.Key] = mockS3Object{data: mock.objects[recentRef.Key].data, modTime: now.Add(-5 * time.Minute)}
	mock.mu.Unlock()

	// Paginated List works across maxListKeys=2.
	listed, err := store.List(ctx, "proj-a/")
	if err != nil || len(listed) != 3 {
		t.Fatalf("expected 3 listed objects across pages, got %d, err=%v", len(listed), err)
	}

	// Retention cleanup removes only expired unreferenced objects.
	deleted, err := workbench.CleanupUnreferencedPayloads(ctx, store, "proj-a/", map[string]bool{keepRef.Key: true}, time.Hour, now)
	if err != nil || deleted != 1 {
		t.Fatalf("expected 1 orphan deleted, got %d, err=%v", deleted, err)
	}
	if _, err := store.Get(ctx, keepRef); err != nil {
		t.Fatalf("referenced object should remain: %v", err)
	}
	if _, err := store.Get(ctx, recentRef); err != nil {
		t.Fatalf("recent unreferenced upload should remain within retention window: %v", err)
	}
	if _, err := store.Get(ctx, oldRef); !errors.Is(err, workbench.ErrNotFound) {
		t.Fatalf("expired orphan should have been deleted, got %v", err)
	}
}

func TestS3StorePrefixAndCredentials(t *testing.T) {
	endpoint, client, mock := newMockS3Client("bucket1")

	secretPath := filepath.Join(t.TempDir(), "s3.json")
	if err := os.WriteFile(secretPath, []byte(`{"accessKeyId":"file-ak","secretAccessKey":"file-sk","sessionToken":"file-st"}`), 0600); err != nil {
		t.Fatal(err)
	}
	ak, sk, st, err := LoadS3Credentials(secretPath, func(string) string { return "" })
	if err != nil || ak != "file-ak" || sk != "file-sk" || st != "file-st" {
		t.Fatalf("unexpected file credentials: %q %q %q err=%v", ak, sk, st, err)
	}

	ak2, sk2, st2, err := LoadS3Credentials("", func(k string) string {
		switch k {
		case "CADTS_STORAGE_ACCESS_KEY_ID":
			return "env-ak"
		case "CADTS_STORAGE_SECRET_ACCESS_KEY":
			return "env-sk"
		case "CADTS_STORAGE_SESSION_TOKEN":
			return "env-st"
		default:
			return ""
		}
	})
	if err != nil || ak2 != "env-ak" || sk2 != "env-sk" || st2 != "env-st" {
		t.Fatalf("unexpected env credentials: %q %q %q err=%v", ak2, sk2, st2, err)
	}

	store, err := NewS3Store(S3Config{
		Endpoint:        endpoint,
		Bucket:          "bucket1",
		Prefix:          "prod/cadts",
		AccessKeyID:     ak,
		SecretAccessKey: sk,
		ForcePathStyle:  true,
		Client:          client,
	})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := store.Put(t.Context(), "proj 1", "manifest", "v1", []byte(`{"v":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(ref.Key, "prod/cadts/") {
		t.Fatalf("expected key under prefix, got %q", ref.Key)
	}
	mock.mu.Lock()
	_, storedUnderPrefixedKey := mock.objects[ref.Key]
	mock.mu.Unlock()
	if !storedUnderPrefixedKey {
		t.Fatalf("expected object stored under prefixed key %q", ref.Key)
	}
	if _, err := store.Get(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
	if got, err := store.List(t.Context(), fmt.Sprintf("proj_201/")); err != nil || len(got) != 1 || got[0].Key != ref.Key {
		t.Fatalf("unexpected prefixed list: %+v, err=%v", got, err)
	}
}

func TestS3ArtifactStoreMultiProviderReplay(t *testing.T) {
	endpoint, client, _ := newMockS3Client("cadts-artifacts")
	s3Store, err := NewS3Store(S3Config{
		Endpoint:        endpoint,
		Bucket:          "cadts-artifacts",
		Prefix:          "prod",
		AccessKeyID:     "test-ak",
		SecretAccessKey: "test-sk",
		ForcePathStyle:  true,
		Client:          client,
	})
	if err != nil {
		t.Fatal(err)
	}
	artifactsA, err := NewS3ArtifactStore(s3Store, "")
	if err != nil {
		t.Fatal(err)
	}
	artifactsB, err := NewS3ArtifactStore(s3Store, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := artifactsA.Ping(t.Context()); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	replicaA := reference.Provider{Store: artifactsA}
	replicaB := reference.Provider{Store: artifactsB}
	caller := model.Caller{ProjectID: "proj-s3", UserID: "bob"}
	req := model.FitRequest{
		RequestID: "fit-s3-1",
		Recipe:    model.Recipe{ConnectionID: "ref", Reference: "quadratic/v1", Version: "1.0.0"},
		Inputs: data.Batch{
			IDs:     []string{"1", "2", "3", "4", "5"},
			Columns: []data.Column{{Name: "x", Unit: "bar", Values: []float64{1, 2, 3, 4, 5}}},
		},
		Observations: data.Batch{
			IDs:     []string{"1", "2", "3", "4", "5"},
			Columns: []data.Column{{Name: "y", Unit: "L", Values: []float64{2.1, 6.2, 12.1, 20.0, 30.2}}},
		},
	}

	handle, err := replicaA.Fit(t.Context(), caller, req)
	if err != nil {
		t.Fatalf("replicaA.Fit: %v", err)
	}
	eval := data.Batch{
		IDs:     []string{"p1"},
		Columns: []data.Column{{Name: "x", Unit: "bar", Values: []float64{3.5}}},
	}
	meanA, err := replicaA.Mean(t.Context(), caller, handle, eval)
	if err != nil {
		t.Fatalf("replicaA.Mean: %v", err)
	}
	meanB, err := replicaB.Mean(t.Context(), caller, handle, eval)
	if err != nil {
		t.Fatalf("replicaB.Mean: %v", err)
	}
	if meanA.Columns[0].Values[0] != meanB.Columns[0].Values[0] {
		t.Fatalf("mean mismatch across S3 replicas: %v vs %v", meanA.Columns[0].Values[0], meanB.Columns[0].Values[0])
	}
	// Mutated RequestID replay fails cleanly with ErrConflict across replicas.
	conflict := req
	conflict.Observations = data.Batch{
		IDs:     req.Observations.IDs,
		Columns: []data.Column{{Name: "y", Unit: "L", Values: []float64{1, 1, 1, 1, 1}}},
	}
	if _, err := replicaB.Fit(t.Context(), caller, conflict); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("expected ErrConflict across S3 replicas, got %v", err)
	}
}
