package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/Luk13Mad/cadts/internal/auth"
)

// AuthStore backs hosted OIDC sessions, PKCE transactions, encrypted delegated
// subject grants, and (issuer, subject) -> user_id resolution in PostgreSQL.
type AuthStore struct {
	db  *sql.DB
	box auth.SecretBox
}

var (
	_ auth.SessionStore     = (*AuthStore)(nil)
	_ auth.GrantStore       = (*AuthStore)(nil)
	_ auth.IdentityResolver = (*AuthStore)(nil)
)

// NewAuthStore binds db with secretBox (encrypted grants) into PostgreSQL auth storage.
func NewAuthStore(db *sql.DB, box auth.SecretBox) (*AuthStore, error) {
	if db == nil {
		return nil, errors.New("postgres db is required")
	}
	return &AuthStore{db: db, box: box}, nil
}

func (s *AuthStore) CreateAuthTransaction(ctx context.Context, tx auth.AuthTransaction) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO auth_transactions (state, code_verifier, nonce, return_to, purpose, expected_user_id, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		tx.State, tx.CodeVerifier, tx.Nonce, tx.ReturnTo, tx.Purpose, tx.ExpectedUserID, tx.ExpiresAt.UTC(),
	)
	return err
}

func (s *AuthStore) ConsumeAuthTransaction(ctx context.Context, state string, now time.Time) (auth.AuthTransaction, error) {
	var tx auth.AuthTransaction
	err := s.db.QueryRowContext(ctx, `
		DELETE FROM auth_transactions
		WHERE state = $1
		RETURNING state, code_verifier, nonce, return_to, purpose, expected_user_id, expires_at`,
		state,
	).Scan(&tx.State, &tx.CodeVerifier, &tx.Nonce, &tx.ReturnTo, &tx.Purpose, &tx.ExpectedUserID, &tx.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return auth.AuthTransaction{}, auth.ErrTransactionNotFound
	}
	if err != nil {
		return auth.AuthTransaction{}, err
	}
	if !tx.ExpiresAt.IsZero() && now.After(tx.ExpiresAt) {
		return auth.AuthTransaction{}, auth.ErrTransactionNotFound
	}
	return tx, nil
}

func (s *AuthStore) CreateSession(ctx context.Context, session auth.Session) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO sessions (id, user_id, issuer, subject, csrf_token, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		session.ID, session.UserID, session.Issuer, session.Subject, session.CSRFToken, session.ExpiresAt.UTC(),
	)
	return err
}

func (s *AuthStore) GetSession(ctx context.Context, id string, now time.Time) (auth.Session, error) {
	var sess auth.Session
	err := s.db.QueryRowContext(ctx, `
		SELECT id, user_id, issuer, subject, csrf_token, expires_at
		FROM sessions
		WHERE id = $1`, id,
	).Scan(&sess.ID, &sess.UserID, &sess.Issuer, &sess.Subject, &sess.CSRFToken, &sess.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return auth.Session{}, auth.ErrSessionNotFound
	}
	if err != nil {
		return auth.Session{}, err
	}
	if !sess.ExpiresAt.IsZero() && now.After(sess.ExpiresAt) {
		_, _ = s.db.ExecContext(ctx, `DELETE FROM sessions WHERE id = $1`, id)
		return auth.Session{}, auth.ErrSessionNotFound
	}
	return sess, nil
}

func (s *AuthStore) DeleteSession(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM sessions WHERE id = $1`, id)
	return err
}

func (s *AuthStore) PutGrant(ctx context.Context, grant auth.UserGrant) error {
	encAccess, err := s.box.Seal([]byte(grant.AccessToken))
	if err != nil {
		return fmt.Errorf("encrypt access grant: %w", err)
	}
	var encRefresh []byte
	if grant.RefreshToken != "" {
		encRefresh, err = s.box.Seal([]byte(grant.RefreshToken))
		if err != nil {
			return fmt.Errorf("encrypt refresh grant: %w", err)
		}
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO subject_grants (user_id, issuer, access_token_enc, refresh_token_enc, scope, expires_at, allow_refresh, revoked_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, NOW())
		ON CONFLICT (user_id, issuer)
		DO UPDATE SET access_token_enc = EXCLUDED.access_token_enc,
			refresh_token_enc = EXCLUDED.refresh_token_enc,
			scope = EXCLUDED.scope,
			expires_at = EXCLUDED.expires_at,
			allow_refresh = EXCLUDED.allow_refresh,
			revoked_at = NULL,
			updated_at = NOW()`,
		grant.UserID, grant.Issuer, encAccess, encRefresh, grant.Scope, grant.ExpiresAt.UTC(), grant.AllowRefresh,
	)
	return err
}

func (s *AuthStore) GetGrant(ctx context.Context, userID, issuer string) (auth.UserGrant, error) {
	var grant auth.UserGrant
	var encAccess, encRefresh []byte
	var revoked sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT access_token_enc, refresh_token_enc, scope, expires_at, allow_refresh, revoked_at
		FROM subject_grants
		WHERE user_id = $1 AND issuer = $2`,
		userID, issuer,
	).Scan(&encAccess, &encRefresh, &grant.Scope, &grant.ExpiresAt, &grant.AllowRefresh, &revoked)
	if errors.Is(err, sql.ErrNoRows) {
		return auth.UserGrant{}, auth.ErrGrantNotFound
	}
	if err != nil {
		return auth.UserGrant{}, err
	}
	grant.UserID = userID
	grant.Issuer = issuer
	if revoked.Valid {
		grant.RevokedAt = revoked.Time
		return grant, nil
	}
	if len(encAccess) > 0 {
		plain, err := s.box.Open(encAccess)
		if err != nil {
			return auth.UserGrant{}, fmt.Errorf("decrypt access grant: %w", err)
		}
		grant.AccessToken = string(plain)
	}
	if len(encRefresh) > 0 {
		plain, err := s.box.Open(encRefresh)
		if err != nil {
			return auth.UserGrant{}, fmt.Errorf("decrypt refresh grant: %w", err)
		}
		grant.RefreshToken = string(plain)
	}
	return grant, nil
}

func (s *AuthStore) RevokeGrant(ctx context.Context, userID, issuer string, at time.Time) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE subject_grants
		SET access_token_enc = ''::bytea, refresh_token_enc = ''::bytea, revoked_at = $3, updated_at = NOW()
		WHERE user_id = $1 AND issuer = $2`,
		userID, issuer, at.UTC(),
	)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return auth.ErrGrantNotFound
	}
	return nil
}

func (s *AuthStore) ResolveIdentity(ctx context.Context, issuer, subject, email, displayName string) (string, error) {
	if issuer == "" || subject == "" {
		return "", errors.New("issuer and subject are required")
	}
	var userID string
	err := s.db.QueryRowContext(ctx,
		`SELECT user_id FROM external_identities WHERE issuer = $1 AND subject = $2`,
		issuer, subject,
	).Scan(&userID)
	if err == nil {
		return userID, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	userID = "u-" + rand.Text()
	if err := EnsureUser(ctx, tx, userID, displayName, email); err != nil {
		return "", err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO external_identities (issuer, subject, user_id)
		VALUES ($1, $2, $3)
		ON CONFLICT (issuer, subject) DO NOTHING`,
		issuer, subject, userID,
	); err != nil {
		return "", err
	}
	if err := tx.QueryRowContext(ctx,
		`SELECT user_id FROM external_identities WHERE issuer = $1 AND subject = $2`,
		issuer, subject,
	).Scan(&userID); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return userID, nil
}
