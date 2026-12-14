-- Enforce at most one ACTIVE payment per order_id, while keeping full
-- attempt history: FAILED / VOIDED / REFUNDED rows are terminal and do not
-- block a new attempt for the same order.
--
-- Existing databases may already contain duplicate active rows for an order
-- (created before this constraint, e.g. retries without idempotency keys).
-- Resolve them deterministically before creating the index: keep the newest
-- active row per order, mark older active duplicates FAILED.
WITH ranked AS (
    SELECT id,
           ROW_NUMBER() OVER (
               PARTITION BY order_id
               ORDER BY created_at DESC, id DESC
           ) AS rn
    FROM payments
    WHERE state IN ('PENDING', 'AUTHORIZED', 'CAPTURED')
)
UPDATE payments p
SET state = 'FAILED', updated_at = NOW()
FROM ranked r
WHERE p.id = r.id AND r.rn > 1;

CREATE UNIQUE INDEX IF NOT EXISTS idx_payments_one_active_per_order
    ON payments(order_id)
    WHERE state IN ('PENDING', 'AUTHORIZED', 'CAPTURED');
