use sqlx::PgPool;
use uuid::Uuid;
use crate::domain::models::{Payment, PaymentState};
use crate::domain::errors::GatewayError;
use chrono::{DateTime, Utc};

/// A minimal view of a payment joined with its inflight row, returned by
/// `list_stuck`.  Contains only the fields the recovery worker needs so we
/// avoid selecting full card / PII columns unnecessarily.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct StuckPayment {
    pub id: Uuid,
    pub state: PaymentState,
    pub bank_reference: Option<String>,
    pub amount_cents: i64,
    /// Which bank operation was in progress ('authorize','capture','void','refund').
    pub operation: Option<String>,
    /// The internal bank idempotency key the gateway sent on the original call.
    /// Always present for payments created after migration 0006.
    pub bank_key: Option<String>,
    /// Optional client Idempotency-Key header associated with the in-flight request.
    pub client_key: Option<String>,
}

#[derive(Clone)]
pub struct Repository {
    pool: PgPool,
}

impl Repository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Insert a brand-new payment receipt in PENDING state.
    ///
    /// Enforces at most one ACTIVE payment per `order_id` via the partial
    /// unique index `idx_payments_one_active_per_order` (migration 0009):
    /// a violation surfaces as `DuplicateActivePayment`, not a raw storage error.
    pub async fn create_payment(&self, payment: &Payment) -> Result<(), GatewayError> {
        match sqlx::query(
            r#"
            INSERT INTO payments (
                id, order_id, customer_id, amount_cents, currency,
                state, bank_reference, last_four, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            "#,
        )
        .bind(payment.id)
        .bind(&payment.order_id)
        .bind(&payment.customer_id)
        .bind(payment.amount_cents)
        .bind(&payment.currency)
        .bind(payment.state)
        .bind(&payment.bank_reference)
        .bind(&payment.last_four)
        .bind(payment.created_at)
        .bind(payment.updated_at)
        .execute(&self.pool)
        .await
        {
            Ok(_) => Ok(()),
            Err(sqlx::Error::Database(ref db))
                if db.code().as_deref() == Some("23505")
                    && db.constraint() == Some("idx_payments_one_active_per_order") =>
            {
                Err(GatewayError::DuplicateActivePayment(payment.order_id.clone()))
            }
            Err(e) => Err(GatewayError::Storage(e.to_string())),
        }
    }

    /// Fetch a single payment by its internal UUID.
    pub async fn get_payment(&self, id: Uuid) -> Result<Option<Payment>, GatewayError> {
        let row = sqlx::query_as::<_, Payment>("SELECT * FROM payments WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(row)
    }

    /// Lookup by the order service's own order ID (newest first if retries created earlier rows).
    pub async fn get_by_order(&self, order_id: &str) -> Result<Option<Payment>, GatewayError> {
        let row = sqlx::query_as::<_, Payment>(
            "SELECT * FROM payments WHERE order_id = $1 ORDER BY created_at DESC LIMIT 1"
        )
            .bind(order_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(row)
    }

    /// All payments for a customer, newest first.
    pub async fn list_by_customer(&self, customer_id: &str) -> Result<Vec<Payment>, GatewayError> {
        let rows = sqlx::query_as::<_, Payment>(
            "SELECT * FROM payments WHERE customer_id = $1 ORDER BY created_at DESC"
        )
        .bind(customer_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(rows)
    }

    /// Find payments mid-bank-call that may be stuck after a crash or timeout.
    /// Returns a lightweight `StuckPayment` that includes the inflight operation,
    /// bank_key, and optional client_key so the recovery worker can replay the
    /// correct bank call and skip rows actively leased by another worker.
    pub async fn list_stuck(&self, older_than_seconds: i64) -> Result<Vec<StuckPayment>, GatewayError> {
        let rows = sqlx::query_as::<_, StuckPayment>(
            r#"
            SELECT p.id,
                   p.state,
                   p.amount_cents,
                   p.bank_reference,
                   i.operation,
                   i.bank_key,
                   i.client_key
            FROM payments p
            JOIN inflight i ON p.id = i.payment_id
            WHERE i.started_at < NOW() - ($1 * interval '1 second')
              AND (i.locked_until IS NULL OR i.locked_until < NOW())
            "#,
        )
        .bind(older_than_seconds)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(rows)
    }

    /// Atomically acquire a time-bounded recovery lease on a stuck payment so
    /// concurrent workers skip it. Returns true if this worker won the claim.
    pub async fn claim_inflight(&self, id: Uuid, lease_seconds: i64) -> Result<bool, GatewayError> {
        let claimed = sqlx::query(
            r#"
            UPDATE inflight
            SET attempt      = attempt + 1,
                locked_until = NOW() + ($2 * interval '1 second')
            WHERE payment_id = $1
              AND (locked_until IS NULL OR locked_until < NOW())
            RETURNING payment_id
            "#,
        )
        .bind(id)
        .bind(lease_seconds)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?
        .is_some();
        Ok(claimed)
    }

    /// Upsert an in-flight marker before a bank call.
    ///
    /// `operation` names the bank call in progress ('authorize', 'capture', 'void', 'refund').
    /// `bank_key` is the UUID the gateway generated and sent to the bank as its
    /// `Idempotency-Key` header — stored here so the recovery worker can replay
    /// the exact same call and let the bank deduplicate it.
    /// `client_key` is the optional client `Idempotency-Key` so recovery can
    /// mark it completed atomically if it finishes the operation.
    pub async fn claim_inflight_upsert(
        &self,
        id: Uuid,
        operation: &str,
        bank_key: &str,
        client_key: Option<&str>,
    ) -> Result<(), GatewayError> {
        sqlx::query(
            r#"
            INSERT INTO inflight (payment_id, started_at, attempt, operation, bank_key, client_key, locked_until)
            VALUES ($1, NOW(), 1, $2, $3, $4, NULL)
            ON CONFLICT (payment_id) DO UPDATE
                SET attempt      = inflight.attempt + 1,
                    started_at   = NOW(),
                    operation    = $2,
                    bank_key     = $3,
                    client_key   = $4,
                    locked_until = NULL
            "#,
        )
        .bind(id)
        .bind(operation)
        .bind(bank_key)
        .bind(client_key)
        .execute(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(())
    }

    /// Compare-and-set inflight claim for capture/void/refund transitions.
    ///
    /// Wins only if the payment is still in `expected_from` state AND no
    /// other transition holds an unexpired inflight lease. This serializes
    /// concurrent transitions on the same payment *before* any bank call:
    /// the loser gets `false` (→ 409) without touching the bank, instead of
    /// both racers calling the bank and the DB optimistic guard only
    /// rejecting the second commit afterwards. A crashed attempt's claim
    /// can be taken over once its 60s lease expires (attempt incremented,
    /// exactly like `claim_inflight_upsert`).
    pub async fn claim_inflight_cas(
        &self,
        id: Uuid,
        operation: &str,
        bank_key: &str,
        client_key: Option<&str>,
        expected_from: PaymentState,
    ) -> Result<bool, GatewayError> {
        let claimed = sqlx::query_scalar::<_, bool>(
            r#"
            WITH ins AS (
                INSERT INTO inflight (payment_id, started_at, attempt, operation, bank_key, client_key, locked_until)
                SELECT $1, NOW(), 1, $2, $3, $4, NOW() + interval '60 seconds'
                FROM payments
                WHERE id = $1 AND state = $5
                ON CONFLICT (payment_id) DO NOTHING
                RETURNING payment_id
            ), upd AS (
                UPDATE inflight i
                SET attempt = i.attempt + 1,
                    started_at = NOW(),
                    operation = $2,
                    bank_key = $3,
                    client_key = $4,
                    locked_until = NOW() + interval '60 seconds'
                FROM payments p
                WHERE i.payment_id = $1
                  AND p.id = i.payment_id
                  AND p.state = $5
                  AND (i.locked_until IS NULL OR i.locked_until < NOW())
                RETURNING i.payment_id
            )
            SELECT EXISTS (SELECT 1 FROM ins) OR EXISTS (SELECT 1 FROM upd)
            "#,
        )
        .bind(id)
        .bind(operation)
        .bind(bank_key)
        .bind(client_key)
        .bind(expected_from)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(claimed)
    }

    /// Remove the in-flight marker after a bank call completes.
    pub async fn clear_inflight(&self, id: Uuid) -> Result<(), GatewayError> {
        sqlx::query(
            "DELETE FROM inflight WHERE payment_id = $1",
        )
        .bind(id)
        .execute(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(())
    }

    /// Atomically commit all post-bank-call writes in a single transaction:
    ///
    /// 1. Advance the payment state (with optimistic `from` guard) and append
    ///    a `state_history` row.
    /// 2. Optionally set `authorized_at` (authorize operation only).
    /// 3. Optionally mark the client idempotency key 'completed' with the
    ///    serialised payment as the response body.
    /// 4. Delete the inflight marker.
    ///
    /// Returns the updated `Payment` and, when a client key was present, the
    /// serialised response body so the caller can populate the in-memory cache.
    ///
    /// If the process crashes before the commit the inflight marker survives,
    /// and the recovery worker can replay the bank call safely using the stored
    /// `bank_key`.
    pub async fn complete_payment_operation(
        &self,
        payment_id: Uuid,
        from: Option<PaymentState>,
        to: PaymentState,
        bank_reference: Option<String>,
        client_idempotency_key: Option<&str>,
        authorized_at: Option<DateTime<Utc>>,
    ) -> Result<(Payment, Option<String>), GatewayError> {
        let mut tx = self.pool.begin().await
            .map_err(|e| GatewayError::Storage(e.to_string()))?;

        // 1. Update payment state.
        let updated = match from {
            Some(from_state) => {
                sqlx::query_as::<_, Payment>(
                    r#"
                    UPDATE payments
                    SET state = $2, bank_reference = $3, updated_at = NOW()
                    WHERE id = $1 AND state = $4
                    RETURNING *
                    "#,
                )
                .bind(payment_id).bind(to).bind(&bank_reference).bind(from_state)
                .fetch_one(&mut *tx).await
                .map_err(|e| GatewayError::Storage(e.to_string()))?
            }
            None => {
                sqlx::query_as::<_, Payment>(
                    r#"
                    UPDATE payments
                    SET state = $2, bank_reference = $3, updated_at = NOW()
                    WHERE id = $1
                    RETURNING *
                    "#,
                )
                .bind(payment_id).bind(to).bind(&bank_reference)
                .fetch_one(&mut *tx).await
                .map_err(|e| GatewayError::Storage(e.to_string()))?
            }
        };

        // 2. Append audit row.
        sqlx::query(
            r#"
            INSERT INTO state_history (id, payment_id, from_state, to_state, bank_reference, created_at)
            VALUES ($1, $2, $3, $4, $5, NOW())
            "#,
        )
        .bind(Uuid::new_v4()).bind(payment_id).bind(from).bind(to).bind(&bank_reference)
        .execute(&mut *tx).await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;

        // 3. Set authorized_at (authorize operation only).
        if let Some(ts) = authorized_at {
            sqlx::query("UPDATE payments SET authorized_at = $2 WHERE id = $1")
                .bind(payment_id).bind(ts)
                .execute(&mut *tx).await
                .map_err(|e| GatewayError::Storage(e.to_string()))?;
        }

        // 4. Complete the client idempotency key if one was provided.
        let response_body = if let Some(key) = client_idempotency_key {
            let body = serde_json::to_string(&updated)
                .map_err(|e| GatewayError::Internal(format!("serialize: {}", e)))?;
            sqlx::query(
                r#"
                UPDATE idempotency_keys
                SET response_body = $2, status = 'completed', payment_id = $3, completed_at = NOW()
                WHERE key = $1 AND status = 'processing'
                "#,
            )
            .bind(key).bind(&body).bind(payment_id)
            .execute(&mut *tx).await
            .map_err(|e| GatewayError::Storage(e.to_string()))?;
            Some(body)
        } else {
            None
        };

        // 5. Clear the inflight marker.
        sqlx::query("DELETE FROM inflight WHERE payment_id = $1")
            .bind(payment_id)
            .execute(&mut *tx).await
            .map_err(|e| GatewayError::Storage(e.to_string()))?;

        tx.commit().await.map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok((updated, response_body))
    }

    /// Look up an idempotency key. Returns (request_hash, response_body, status)
    /// if present; response_body is None while the key is still 'processing'.
    pub async fn get_idempotency(
        &self,
        key: &str,
    ) -> Result<Option<(String, Option<String>, String)>, GatewayError> {
        let row = sqlx::query_as::<_, (String, Option<String>, String)>(
            "SELECT request_hash, response_body, status FROM idempotency_keys WHERE key = $1",
        )
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(row)
    }

    /// Atomically reserve an idempotency key. Returns true if this caller won
    /// the reservation (key was absent), false if another caller already owns it.
    pub async fn reserve_idempotency(
        &self,
        key: &str,
        request_hash: &str,
        order_id: &str,
        operation: &str,
        payment_id: Option<Uuid>,
    ) -> Result<bool, GatewayError> {
        let inserted = sqlx::query(
            r#"
            INSERT INTO idempotency_keys (key, request_hash, response_body, status, order_id, operation, payment_id)
            VALUES ($1, $2, NULL, 'processing', $3, $4, $5)
            ON CONFLICT (key) DO NOTHING
            "#,
        )
        .bind(key)
        .bind(request_hash)
        .bind(order_id)
        .bind(operation)
        .bind(payment_id)
        .execute(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?
        .rows_affected()
        > 0;
        Ok(inserted)
    }

    /// Link a reserved ('processing') idempotency key to its payment.
    /// Used by `authorize` after the PENDING payment row is inserted, since
    /// the key is reserved before the payment exists (FK would reject
    /// `payment_id` at reservation time). No-op if the key is not processing.
    pub async fn link_idempotency_to_payment(
        &self,
        key: &str,
        payment_id: Uuid,
    ) -> Result<(), GatewayError> {
        sqlx::query(
            r#"
            UPDATE idempotency_keys
            SET payment_id = $2
            WHERE key = $1 AND status = 'processing'
            "#,
        )
        .bind(key)
        .bind(payment_id)
        .execute(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(())
    }

    /// Publish the completed response for an idempotency key, transitioning it
    /// from 'processing' to 'completed'. Links the key to its payment and
    /// records when processing finished. No-op if the key was already completed.
    pub async fn complete_idempotency(
        &self,
        key: &str,
        payment_id: Option<Uuid>,
        response_body: &str,
    ) -> Result<(), GatewayError> {
        sqlx::query(
            r#"
            UPDATE idempotency_keys
            SET response_body = $2, status = 'completed', payment_id = $3, completed_at = NOW()
            WHERE key = $1 AND status = 'processing'
            "#,
        )
        .bind(key)
        .bind(response_body)
        .bind(payment_id)
        .execute(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(())
    }

    /// Find idempotency keys stuck in 'processing' beyond the TTL, in batches.
    /// Returns (key, payment_id, order_id, request_hash, started_at, operation).
    pub async fn list_stale_processing_keys(
        &self,
        older_than_seconds: i64,
        limit: i64,
    ) -> Result<Vec<(String, Option<Uuid>, Option<String>, String, DateTime<Utc>, Option<String>)>, GatewayError> {
        let rows = sqlx::query_as::<_, (String, Option<Uuid>, Option<String>, String, DateTime<Utc>, Option<String>)>(
            r#"
            SELECT key, payment_id, order_id, request_hash, started_at, operation
            FROM idempotency_keys
            WHERE status = 'processing'
              AND started_at < NOW() - ($1 * interval '1 second')
            ORDER BY started_at ASC
            LIMIT $2
            "#,
        )
        .bind(older_than_seconds)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(rows)
    }

    /// Mark an idempotency key as completed using the given payment as the
    /// cached response body. Used by recovery when a stranded key's payment
    /// already reached a terminal state.
    pub async fn mark_idempotency_completed_from_payment(
        &self,
        key: &str,
        payment: &Payment,
    ) -> Result<(), GatewayError> {
        let response_body = serde_json::to_string(payment)
            .map_err(|e| GatewayError::Internal(format!("serialize: {}", e)))?;
        self.complete_idempotency(key, Some(payment.id), &response_body).await
    }

    /// Delete a stranded processing idempotency key so a safe retry can proceed.
    pub async fn delete_idempotency_key(&self, key: &str) -> Result<(), GatewayError> {
        sqlx::query(
            "DELETE FROM idempotency_keys WHERE key = $1 AND status = 'processing'",
        )
        .bind(key)
        .execute(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(())
    }

    /// Purge completed idempotency keys completed more than
    /// `older_than_seconds` ago (age measured from `completed_at`, falling
    /// back to `started_at` for legacy rows stamped before migration 0010).
    /// Completed keys are otherwise retained forever; after purging, the
    /// client key may be reused for a new logical request. Returns the
    /// number of rows deleted. `processing` keys are never touched here
    /// (recovery reconciles those).
    pub async fn purge_completed_idempotency_keys(
        &self,
        older_than_seconds: i64,
    ) -> Result<u64, GatewayError> {
        let deleted = sqlx::query(
            r#"
            DELETE FROM idempotency_keys
            WHERE status = 'completed'
              AND COALESCE(completed_at, started_at) < NOW() - ($1 * interval '1 second')
            "#,
        )
        .bind(older_than_seconds)
        .execute(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?
        .rows_affected();
        Ok(deleted)
    }

    /// Set the authorized_at timestamp on a payment.
    #[allow(dead_code)]
    pub async fn set_authorized_at(
        &self,
        id: Uuid,
        authorized_at: DateTime<Utc>,
    ) -> Result<(), GatewayError> {
        sqlx::query(
            "UPDATE payments SET authorized_at = $2 WHERE id = $1",
        )
        .bind(id)
        .bind(authorized_at)
        .execute(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(())
    }

    /// Find PENDING payments older than `older_than_seconds` that have NO
    /// inflight row, in batches. These are authorizations that crashed before
    /// the inflight marker was written (or whose marker was cleared by a
    /// failed cleanup) — `list_stuck` cannot see them. Recovery marks them
    /// FAILED so they stop squatting on the one-active-payment-per-order slot.
    pub async fn list_stale_pending_no_inflight(
        &self,
        older_than_seconds: i64,
        limit: i64,
    ) -> Result<Vec<Payment>, GatewayError> {
        let rows = sqlx::query_as::<_, Payment>(
            r#"
            SELECT id, order_id, customer_id, amount_cents, currency, state,
                   bank_reference, last_four, created_at, updated_at, authorized_at
            FROM payments p
            WHERE p.state = 'PENDING'
              AND p.created_at < NOW() - ($1 * interval '1 second')
              AND NOT EXISTS (
                  SELECT 1 FROM inflight i WHERE i.payment_id = p.id
              )
            ORDER BY p.created_at ASC
            LIMIT $2
            "#,
        )
        .bind(older_than_seconds)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(rows)
    }

    /// Delete a still-`processing` idempotency key linked to a payment
    /// (used when recovery fails a stale PENDING attempt with no inflight
    /// row to carry the client key).
    pub async fn delete_processing_key_for_payment(
        &self,
        payment_id: Uuid,
    ) -> Result<(), GatewayError> {
        sqlx::query(
            "DELETE FROM idempotency_keys WHERE payment_id = $1 AND status = 'processing'",
        )
        .bind(payment_id)
        .execute(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(())
    }

    /// Find AUTHORIZED payments older than the TTL, in batches.
    pub async fn list_stale_authorized(
        &self,
        older_than_seconds: i64,
        limit: i64,
    ) -> Result<Vec<Payment>, GatewayError> {
        let rows = sqlx::query_as::<_, Payment>(
            r#"
            SELECT id, order_id, customer_id, amount_cents, currency, state,
                   bank_reference, last_four, created_at, updated_at, authorized_at
            FROM payments
            WHERE state = 'AUTHORIZED'
              AND authorized_at IS NOT NULL
              AND authorized_at < NOW() - ($1 * interval '1 second')
            ORDER BY authorized_at ASC
            LIMIT $2
            "#,
        )
        .bind(older_than_seconds)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| GatewayError::Storage(e.to_string()))?;
        Ok(rows)
    }
}
