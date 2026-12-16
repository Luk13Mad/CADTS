package reference

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"sync"
)

// ArtifactStore persists fitted reference-provider artifacts across replicas.
type ArtifactStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	PutIfAbsent(ctx context.Context, key string, data []byte) ([]byte, bool, error)
	Ping(ctx context.Context) error
}

// MemoryArtifactStore is an in-process ArtifactStore for multi-replica tests and
// shared-store simulations.
type MemoryArtifactStore struct {
	mu      sync.RWMutex
	objects map[string][]byte
}

// NewMemoryArtifactStore constructs an empty in-memory ArtifactStore.
func NewMemoryArtifactStore() *MemoryArtifactStore {
	return &MemoryArtifactStore{objects: map[string][]byte{}}
}

func (m *MemoryArtifactStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	data, ok := m.objects[key]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return bytes.Clone(data), nil
}

func (m *MemoryArtifactStore) PutIfAbsent(ctx context.Context, key string, data []byte) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.objects == nil {
		m.objects = map[string][]byte{}
	}
	if existing, ok := m.objects[key]; ok {
		return bytes.Clone(existing), false, nil
	}
	m.objects[key] = bytes.Clone(data)
	return nil, true, nil
}

func (m *MemoryArtifactStore) Ping(ctx context.Context) error {
	if m == nil {
		return errors.New("artifact store is nil")
	}
	return ctx.Err()
}
