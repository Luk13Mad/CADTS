CREATE TABLE IF NOT EXISTS sessions (
	id         TEXT PRIMARY KEY,
	user_id    TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
	issuer     TEXT NOT NULL,
	subject    TEXT NOT NULL,
	csrf_token TEXT NOT NULL,
	expires_at TIMESTAMPTZ NOT NULL,
	created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS auth_transactions (
	state            TEXT PRIMARY KEY,
	code_verifier    TEXT NOT NULL,
	nonce            TEXT NOT NULL,
	return_to        TEXT NOT NULL,
	purpose          TEXT NOT NULL,
	expected_user_id TEXT NOT NULL DEFAULT '',
	expires_at       TIMESTAMPTZ NOT NULL,
	created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS subject_grants (
	user_id           TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
	issuer            TEXT NOT NULL,
	access_token_enc  BYTEA NOT NULL,
	refresh_token_enc BYTEA NOT NULL DEFAULT ''::bytea,
	scope             TEXT NOT NULL DEFAULT '',
	expires_at        TIMESTAMPTZ NOT NULL,
	allow_refresh     BOOLEAN NOT NULL DEFAULT FALSE,
	revoked_at        TIMESTAMPTZ,
	updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
	PRIMARY KEY (user_id, issuer)
);

ALTER TABLE provider_connections ADD COLUMN IF NOT EXISTS recipes_json JSONB NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE provider_connections ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS waiting_since TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_sessions_user ON sessions (user_id);
CREATE INDEX IF NOT EXISTS idx_jobs_waiting ON jobs (status, waiting_since) WHERE status = 'awaiting_authorization';
