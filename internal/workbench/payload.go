package workbench

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const payloadFormatV1 = "v1"

// PayloadRef points to an immutable blob stored in a PayloadStore.
type PayloadRef struct {
	Key           string `json:"key"`
	SizeBytes     int64  `json:"sizeBytes"`
	SHA256        string `json:"sha256"`
	FormatVersion string `json:"formatVersion"`
}

// PayloadObject describes one stored object discovered via List.
type PayloadObject struct {
	Key          string
	SizeBytes    int64
	LastModified time.Time
}

// PayloadStore persists and verifies immutable dataset, manifest, and result payloads.
type PayloadStore interface {
	Put(ctx context.Context, projectID, kind, id string, data []byte) (PayloadRef, error)
	Get(ctx context.Context, ref PayloadRef) ([]byte, error)
	Delete(ctx context.Context, ref PayloadRef) error
}

// ListablePayloadStore extends PayloadStore with prefix listing for retention-window
// unreferenced payload cleanup.
type ListablePayloadStore interface {
	PayloadStore
	List(ctx context.Context, prefix string) ([]PayloadObject, error)
}

// CleanupUnreferencedPayloads removes objects under prefix whose keys are absent
// from referenced and whose age at now is at least minAge, protecting in-flight
// uploads and newly created blobs within the retention window.
func CleanupUnreferencedPayloads(ctx context.Context, store ListablePayloadStore, prefix string, referenced map[string]bool, minAge time.Duration, now time.Time) (int, error) {
	if store == nil {
		return 0, invalidErr("payload store is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	objects, err := store.List(ctx, prefix)
	if err != nil {
		return 0, err
	}
	deleted := 0
	for _, obj := range objects {
		if referenced[obj.Key] {
			continue
		}
		if minAge > 0 && now.Sub(obj.LastModified) < minAge {
			continue
		}
		if err := store.Delete(ctx, PayloadRef{Key: obj.Key}); err != nil {
			return deleted, err
		}
		deleted++
	}
	return deleted, nil
}

// LocalPayloadStore persists immutable payload blobs on the local filesystem.
type LocalPayloadStore struct {
	dir string
}

// NewLocalPayloadStore returns a filesystem-backed PayloadStore under dir.
func NewLocalPayloadStore(dir string) *LocalPayloadStore {
	return &LocalPayloadStore{dir: dir}
}

// PayloadKey returns the canonical slash-separated immutable object key.
func PayloadKey(projectID, kind, id string) (string, error) {
	for _, part := range []struct {
		name, val string
	}{{"projectID", projectID}, {"kind", kind}, {"id", id}} {
		if strings.TrimSpace(part.val) == "" {
			return "", invalidErr(part.name + " is required for payload key")
		}
	}
	return fmt.Sprintf("%s/%s/%s.json", sanitizeKeySegment(projectID), sanitizeKeySegment(kind), sanitizeKeySegment(id)), nil
}

func sanitizeKeySegment(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			b.WriteRune(r)
		default:
			fmt.Fprintf(&b, "_%02x", r)
		}
	}
	return b.String()
}

func (s *LocalPayloadStore) pathFor(key string) (string, error) {
	if strings.TrimSpace(key) == "" || strings.Contains(key, "..") || filepath.IsAbs(key) {
		return "", invalidErr("invalid payload key")
	}
	cleaned := filepath.Clean(filepath.FromSlash(key))
	if cleaned == "." || strings.HasPrefix(cleaned, "..") {
		return "", invalidErr("invalid payload key")
	}
	full := filepath.Join(s.dir, cleaned)
	rel, err := filepath.Rel(s.dir, full)
	if err != nil || strings.HasPrefix(rel, "..") {
		return "", invalidErr("invalid payload key")
	}
	return full, nil
}

func (s *LocalPayloadStore) Put(ctx context.Context, projectID, kind, id string, data []byte) (PayloadRef, error) {
	if err := ctx.Err(); err != nil {
		return PayloadRef{}, err
	}
	key, err := PayloadKey(projectID, kind, id)
	if err != nil {
		return PayloadRef{}, err
	}
	full, err := s.pathFor(key)
	if err != nil {
		return PayloadRef{}, err
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	ref := PayloadRef{
		Key:           key,
		SizeBytes:     int64(len(data)),
		SHA256:        digest,
		FormatVersion: payloadFormatV1,
	}
	if err := os.MkdirAll(filepath.Dir(full), 0700); err != nil {
		return PayloadRef{}, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(full), ".payload-")
	if err != nil {
		return PayloadRef{}, err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return PayloadRef{}, err
	}
	if err := os.Link(tmp.Name(), full); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return PayloadRef{}, err
		}
		existing, readErr := os.ReadFile(full)
		if readErr != nil {
			return PayloadRef{}, readErr
		}
		existingSum := sha256.Sum256(existing)
		if hex.EncodeToString(existingSum[:]) == digest {
			return ref, nil
		}
		return PayloadRef{}, fmt.Errorf("%w: payload %s already exists with different content", ErrConflict, key)
	}
	return ref, nil
}

func (s *LocalPayloadStore) Get(ctx context.Context, ref PayloadRef) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	full, err := s.pathFor(ref.Key)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(full)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: payload %s", ErrNotFound, ref.Key)
	}
	if err != nil {
		return nil, err
	}
	if err := VerifyPayload(ref, data); err != nil {
		return nil, err
	}
	return data, nil
}

func (s *LocalPayloadStore) Delete(ctx context.Context, ref PayloadRef) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ref.Key == "" {
		return nil
	}
	full, err := s.pathFor(ref.Key)
	if err != nil {
		return err
	}
	err = os.Remove(full)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func (s *LocalPayloadStore) List(ctx context.Context, prefix string) ([]PayloadObject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var objects []PayloadObject
	err := filepath.WalkDir(s.dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, fs.ErrNotExist) && path == s.dir {
				return nil
			}
			return walkErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() || strings.HasPrefix(d.Name(), ".") {
			return nil
		}
		rel, err := filepath.Rel(s.dir, path)
		if err != nil {
			return err
		}
		key := filepath.ToSlash(rel)
		if prefix != "" && !strings.HasPrefix(key, prefix) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		objects = append(objects, PayloadObject{
			Key:          key,
			SizeBytes:    info.Size(),
			LastModified: info.ModTime().UTC(),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(objects, func(a, b PayloadObject) int { return cmp.Compare(a.Key, b.Key) })
	return objects, nil
}

// VerifyPayload validates format version, byte length, and SHA-256 digest of data against ref.
func VerifyPayload(ref PayloadRef, data []byte) error {
	if ref.FormatVersion != "" && ref.FormatVersion != payloadFormatV1 {
		return fmt.Errorf("unsupported payload format version %q", ref.FormatVersion)
	}
	if ref.SizeBytes >= 0 && int64(len(data)) != ref.SizeBytes {
		return fmt.Errorf("payload %s size mismatch: got %d, want %d", ref.Key, len(data), ref.SizeBytes)
	}
	sum := sha256.Sum256(data)
	if ref.SHA256 != "" && hex.EncodeToString(sum[:]) != ref.SHA256 {
		return fmt.Errorf("payload %s checksum mismatch", ref.Key)
	}
	return nil
}

type memoryBlob struct {
	data    []byte
	modTime time.Time
}

// MemoryPayloadStore is a thread-safe in-memory PayloadStore for tests.
type MemoryPayloadStore struct {
	mu    sync.RWMutex
	blobs map[string]memoryBlob
}

// NewMemoryPayloadStore creates an empty in-memory PayloadStore.
func NewMemoryPayloadStore() *MemoryPayloadStore {
	return &MemoryPayloadStore{blobs: make(map[string]memoryBlob)}
}

func (m *MemoryPayloadStore) Put(ctx context.Context, projectID, kind, id string, data []byte) (PayloadRef, error) {
	if err := ctx.Err(); err != nil {
		return PayloadRef{}, err
	}
	key, err := PayloadKey(projectID, kind, id)
	if err != nil {
		return PayloadRef{}, err
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	ref := PayloadRef{
		Key:           key,
		SizeBytes:     int64(len(data)),
		SHA256:        digest,
		FormatVersion: payloadFormatV1,
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.blobs[key]; ok {
		if bytes.Equal(existing.data, data) {
			return ref, nil
		}
		return PayloadRef{}, fmt.Errorf("%w: payload %s already exists with different content", ErrConflict, key)
	}
	m.blobs[key] = memoryBlob{data: bytes.Clone(data), modTime: time.Now().UTC()}
	return ref, nil
}

func (m *MemoryPayloadStore) Get(ctx context.Context, ref PayloadRef) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	blob, ok := m.blobs[ref.Key]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: payload %s", ErrNotFound, ref.Key)
	}
	if err := VerifyPayload(ref, blob.data); err != nil {
		return nil, err
	}
	return bytes.Clone(blob.data), nil
}

func (m *MemoryPayloadStore) Delete(ctx context.Context, ref PayloadRef) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.blobs, ref.Key)
	m.mu.Unlock()
	return nil
}

func (m *MemoryPayloadStore) List(ctx context.Context, prefix string) ([]PayloadObject, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	objects := make([]PayloadObject, 0, len(m.blobs))
	for key, blob := range m.blobs {
		if prefix != "" && !strings.HasPrefix(key, prefix) {
			continue
		}
		objects = append(objects, PayloadObject{
			Key:          key,
			SizeBytes:    int64(len(blob.data)),
			LastModified: blob.modTime,
		})
	}
	m.mu.RUnlock()
	slices.SortFunc(objects, func(a, b PayloadObject) int { return cmp.Compare(a.Key, b.Key) })
	return objects, nil
}

// SetModTimeForTest overrides an in-memory object's LastModified timestamp for retention tests.
func (m *MemoryPayloadStore) SetModTimeForTest(key string, t time.Time) {
	m.mu.Lock()
	if blob, ok := m.blobs[key]; ok {
		blob.modTime = t.UTC()
		m.blobs[key] = blob
	}
	m.mu.Unlock()
}
