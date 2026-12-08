-- Add operation tracking to idempotency_keys so recovery knows whether
-- a stranded 'processing' key belongs to authorize, capture, void, or refund.
ALTER TABLE idempotency_keys ADD COLUMN IF NOT EXISTS operation TEXT;

-- Add lease-based locking and optional client idempotency key tracking to inflight.
-- locked_until: prevents multiple concurrent RecoveryWorker instances from
--               replaying the same stuck payment simultaneously.
-- client_key:   allows RecoveryWorker to complete the client's idempotency key
--               atomically in the same transaction when replaying a stuck call.
ALTER TABLE inflight ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ;
ALTER TABLE inflight ADD COLUMN IF NOT EXISTS client_key   TEXT;
