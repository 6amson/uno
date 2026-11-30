-- Add operation name and internal bank idempotency key to the inflight table.
--
-- operation:  which bank call was in progress ('authorize','capture','void','refund')
--             so the recovery worker knows which endpoint to replay.
--
-- bank_key:   the UUID the gateway generated and sent to the bank as its
--             Idempotency-Key header.  Always set (even when the client sent no
--             key), so recovery can replay the bank call and let the bank dedup
--             the request rather than guessing the outcome.

ALTER TABLE inflight ADD COLUMN IF NOT EXISTS operation TEXT;
ALTER TABLE inflight ADD COLUMN IF NOT EXISTS bank_key  TEXT;
