-- Record when each idempotency key completed so retention purging measures
-- age from completion, not from reservation (started_at). Legacy completed
-- rows backfill completed_at = started_at (their true completion time is
-- unknown; retention is approximate for them).
ALTER TABLE idempotency_keys
    ADD COLUMN IF NOT EXISTS completed_at TIMESTAMPTZ;

UPDATE idempotency_keys
SET completed_at = started_at
WHERE status = 'completed' AND completed_at IS NULL;
