package auth

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"time"
)

var (
	ErrSessionNotFound     = errors.New("session not found")
	ErrTransactionNotFound = errors.New("auth transaction not found")
	ErrGrantNotFound       = errors.New("subject grant not found")
)

const (
	PurposeLogin     = "login"
	PurposeReconsent = "reconsent"
)

// Session represents an authenticated server-side browser session.
type Session struct {
	ID        string
	UserID    string
	Issuer    string
	Subject   string
	CSRFToken string
	ExpiresAt time.Time
}

// AuthTransaction stores transient PKCE/nonce/CSRF login or re-consent state.
type AuthTransaction struct {
	State          string
	CodeVerifier   string
	Nonce          string
	ReturnTo       string
	Purpose        string
	ExpectedUserID string
	ExpiresAt      time.Time
}

// UserGrant holds a user's encrypted-at-rest delegated grant for OBO token exchange.
type UserGrant struct {
	UserID       string
	Issuer       string
	AccessToken  string
	RefreshToken string
	Scope        string
	ExpiresAt    time.Time
	AllowRefresh bool
	RevokedAt    time.Time
}

// SessionStore persists browser sessions and OIDC authorization transactions across API replicas.
type SessionStore interface {
	CreateAuthTransaction(ctx context.Context, tx AuthTransaction) error
	ConsumeAuthTransaction(ctx context.Context, state string, now time.Time) (AuthTransaction, error)
	CreateSession(ctx context.Context, session Session) error
	GetSession(ctx context.Context, id string, now time.Time) (Session, error)
	DeleteSession(ctx context.Context, id string) error
}

// GrantStore persists user grants used by background workers for RFC 8693 exchange.
type GrantStore interface {
	PutGrant(ctx context.Context, grant UserGrant) error
	GetGrant(ctx context.Context, userID, issuer string) (UserGrant, error)
	RevokeGrant(ctx context.Context, userID, issuer string, at time.Time) error
}

// IdentityResolver maps a verified OIDC (issuer, subject) pair to an internal CADTS user ID.
type IdentityResolver interface {
	ResolveIdentity(ctx context.Context, issuer, subject, email, displayName string) (string, error)
}

// MemoryAuthStore implements SessionStore, GrantStore, and IdentityResolver in memory for tests.
type MemoryAuthStore struct {
	mu         sync.Mutex
	txs        map[string]AuthTransaction
	sessions   map[string]Session
	grants     map[grantKey]UserGrant
	identities map[identityKey]string
}

type grantKey struct{ userID, issuer string }
type identityKey struct{ issuer, subject string }

var (
	_ SessionStore     = (*MemoryAuthStore)(nil)
	_ GrantStore       = (*MemoryAuthStore)(nil)
	_ IdentityResolver = (*MemoryAuthStore)(nil)
)

// NewMemoryAuthStore returns an empty thread-safe MemoryAuthStore.
func NewMemoryAuthStore() *MemoryAuthStore {
	return &MemoryAuthStore{
		txs:        make(map[string]AuthTransaction),
		sessions:   make(map[string]Session),
		grants:     make(map[grantKey]UserGrant),
		identities: make(map[identityKey]string),
	}
}

func (m *MemoryAuthStore) CreateAuthTransaction(_ context.Context, tx AuthTransaction) error {
	m.mu.Lock()
	m.txs[tx.State] = tx
	m.mu.Unlock()
	return nil
}

func (m *MemoryAuthStore) ConsumeAuthTransaction(_ context.Context, state string, now time.Time) (AuthTransaction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tx, ok := m.txs[state]
	if !ok {
		return AuthTransaction{}, ErrTransactionNotFound
	}
	delete(m.txs, state)
	if !tx.ExpiresAt.IsZero() && now.After(tx.ExpiresAt) {
		return AuthTransaction{}, ErrTransactionNotFound
	}
	return tx, nil
}

func (m *MemoryAuthStore) CreateSession(_ context.Context, session Session) error {
	m.mu.Lock()
	m.sessions[session.ID] = session
	m.mu.Unlock()
	return nil
}

func (m *MemoryAuthStore) GetSession(_ context.Context, id string, now time.Time) (Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sess, ok := m.sessions[id]
	if !ok {
		return Session{}, ErrSessionNotFound
	}
	if !sess.ExpiresAt.IsZero() && now.After(sess.ExpiresAt) {
		delete(m.sessions, id)
		return Session{}, ErrSessionNotFound
	}
	return sess, nil
}

func (m *MemoryAuthStore) DeleteSession(_ context.Context, id string) error {
	m.mu.Lock()
	delete(m.sessions, id)
	m.mu.Unlock()
	return nil
}

func (m *MemoryAuthStore) PutGrant(_ context.Context, grant UserGrant) error {
	m.mu.Lock()
	m.grants[grantKey{grant.UserID, grant.Issuer}] = grant
	m.mu.Unlock()
	return nil
}

func (m *MemoryAuthStore) GetGrant(_ context.Context, userID, issuer string) (UserGrant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.grants[grantKey{userID, issuer}]
	if !ok {
		return UserGrant{}, ErrGrantNotFound
	}
	return g, nil
}

func (m *MemoryAuthStore) RevokeGrant(_ context.Context, userID, issuer string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := grantKey{userID, issuer}
	g, ok := m.grants[k]
	if !ok {
		return ErrGrantNotFound
	}
	g.RevokedAt = at
	g.AccessToken = ""
	g.RefreshToken = ""
	m.grants[k] = g
	return nil
}

func (m *MemoryAuthStore) ResolveIdentity(_ context.Context, issuer, subject, _, _ string) (string, error) {
	if issuer == "" || subject == "" {
		return "", errors.New("issuer and subject are required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := identityKey{issuer: issuer, subject: subject}
	if uid, ok := m.identities[k]; ok {
		return uid, nil
	}
	uid := "u-" + rand.Text()
	m.identities[k] = uid
	return uid, nil
}

// MapIdentity pins an external (issuer, subject) to an explicit internal user ID in tests.
func (m *MemoryAuthStore) MapIdentity(issuer, subject, userID string) {
	m.mu.Lock()
	m.identities[identityKey{issuer: issuer, subject: subject}] = userID
	m.mu.Unlock()
}
