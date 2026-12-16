ALTER TABLE jobs ADD COLUMN IF NOT EXISTS retry_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS next_eligible_at TIMESTAMPTZ;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS idempotency_key TEXT NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS request_digest TEXT NOT NULL DEFAULT '';

DROP INDEX IF EXISTS idx_jobs_claim;
CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs (status, next_eligible_at, lease_until, sequence);
CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency_unique ON jobs (project_id, user_id, kind, idempotency_key) WHERE idempotency_key <> '';
