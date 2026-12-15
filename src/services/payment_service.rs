use crate::domain::models::{Payment, CardToken, PaymentState};
use crate::domain::errors::GatewayError;
use crate::domain::state::StateMachine;
use crate::storage::repository::Repository;
use crate::bank::client::{
    BankClient, BankError, AuthorizeRequest, CaptureRequest, VoidRequest, RefundRequest,
};
use crate::services::idempotency::{IdempotencyLayer, IdempotencyOutcome};
use std::future::Future;
use uuid::Uuid;
use chrono::Utc;

/// Maximum age of an authorization before capture is rejected locally (7 days).
pub const AUTH_TTL_SECONDS: i64 = 604_800;

enum PreparedTransition {
    Replay(Payment),
    Proceed { payment: Payment, bank_ref: String, request_hash: Option<String> },
}

/// Deserialize a cached idempotency replay response body into a `Payment`.
///
/// NOTE: this is the response as captured at original completion — a
/// snapshot, not necessarily the payment's current DB state (e.g. a replayed
/// authorize still reports AUTHORIZED after a later capture/refund).
/// Returning the original response is the idempotency contract; callers
/// needing current state should fetch the payment by ID.
fn parse_replayed_payment(response_body: &str) -> Result<Payment, GatewayError> {
    serde_json::from_str(response_body)
        .map_err(|e| GatewayError::Internal(format!("bad cached response: {}", e)))
}

#[derive(Clone)]
pub struct PaymentService {
    pub repo: Repository,
    bank: BankClient,
    idempotency: IdempotencyLayer,
}

impl PaymentService {
    pub fn new(repo: Repository, bank: BankClient, idempotency: IdempotencyLayer) -> Self {
        Self { repo, bank, idempotency }
    }

    /// Authorize a payment: validate inputs & idempotency, write PENDING receipt,
    /// call bank, then atomically transition PENDING → AUTHORIZED, store bank
    /// reference, record authorized_at, complete the client idempotency key,
    /// and clear the inflight marker — all in a single transaction.
    /// The client idempotency key is REQUIRED here (one per logical attempt,
    /// reused on retries): authorize creates a new payment, so without it a
    /// retry after a timeout would double-authorize. At most one ACTIVE
    /// (PENDING/AUTHORIZED/CAPTURED) payment per order is allowed (DB partial
    /// unique index); FAILED/VOIDED/REFUNDED attempts free the slot. A bank
    /// failure transitions the attempt to FAILED and deletes the reserved key.
    pub async fn authorize(
        &self,
        order_id: String,
        customer_id: String,
        amount_cents: i64,
        card_token: CardToken,
        idempotency_key: Option<String>,
    ) -> Result<Payment, GatewayError> {
        if amount_cents <= 0 {
            return Err(GatewayError::Validation("amount_cents must be positive".into()));
        }
        if order_id.trim().is_empty() {
            return Err(GatewayError::Validation("order_id must not be empty".into()));
        }
        if customer_id.trim().is_empty() {
            return Err(GatewayError::Validation("customer_id must not be empty".into()));
        }
        if !(1..=12).contains(&card_token.expiry_month) {
            return Err(GatewayError::Validation(
                "card_expiry_month must be between 1 and 12".into(),
            ));
        }
        // Idempotency key is compulsory for authorize: it is the only thing
        // that makes a client retry after a timeout safe (no duplicate hold).
        // Capture/void/refund keep it optional (they target an existing payment).
        if idempotency_key.as_deref().map(str::trim).filter(|k| !k.is_empty()).is_none() {
            return Err(GatewayError::Validation(
                "Idempotency-Key header is required for authorize".into(),
            ));
        }

        let id = Uuid::new_v4();

        // ── Client-facing idempotency check ──────────────────────────────────
        // Reserve with payment_id=None: the payment row does not exist yet,
        // so linking `id` here would violate idempotency_keys_payment_id_fkey.
        // The key is linked to the payment right after create_payment below.
        let mut reserved_hash: Option<String> = None;
        if let Some(key) = &idempotency_key {
            match self.idempotency.check_or_reserve(
                key, "authorize", &order_id, amount_cents, &card_token.last_four, None,
            ).await? {
                IdempotencyOutcome::Replay(response_body) => {
                    return Ok(parse_replayed_payment(&response_body)?);
                }
                IdempotencyOutcome::Reserved(hash) => reserved_hash = Some(hash),
            }
        }

        // ── Write PENDING receipt (source of truth) ───────────────────────
        let now = Utc::now();
        let payment = Payment {
            id,
            order_id: order_id.clone(),
            customer_id: customer_id.clone(),
            amount_cents,
            currency: "USD".to_string(),
            state: PaymentState::Pending,
            bank_reference: None,
            last_four: Some(card_token.last_four.clone()),
            created_at: now,
            updated_at: now,
            authorized_at: None,
        };
        if let Err(e) = self.repo.create_payment(&payment).await {
            self.cleanup_reserved_key(idempotency_key.as_deref()).await;
            return Err(e);
        }

        // ── Link the reserved key to the now-existing payment ─────────────
        // (before the bank call, so recovery can find the exact payment)
        if let Some(key) = &idempotency_key {
            if let Err(e) = self.repo.link_idempotency_to_payment(key, id).await {
                self.fail_pending_authorize(id, idempotency_key.as_deref()).await;
                return Err(e);
            }
        }

        // ── Generate internal bank key and mark in-flight ─────────────────
        let bank_key = Uuid::new_v4().to_string();
        if let Err(e) = self
            .repo
            .claim_inflight_upsert(id, "authorize", &bank_key, idempotency_key.as_deref())
            .await
        {
            self.fail_pending_authorize(id, idempotency_key.as_deref()).await;
            return Err(e);
        }

        // ── Call bank (using our internal key, not the client's) ──────────
        let bank_resp = self.bank.authorize(
            AuthorizeRequest {
                card_number: card_token.card_number.clone(),
                cvv: card_token.cvv.clone(),
                expiry_month: card_token.expiry_month,
                expiry_year: card_token.expiry_year,
                amount: amount_cents,
            },
            Some(&bank_key),
        ).await;

        let bank_resp = match bank_resp {
            Ok(r) => r,
            Err(e) => {
                self.fail_pending_authorize(id, idempotency_key.as_deref()).await;
                return Err(GatewayError::Bank(e.to_string()));
            }
        };

        self.commit_operation(
            &payment,
            Some(PaymentState::Pending),
            PaymentState::Authorized,
            Some(bank_resp.authorization_id),
            idempotency_key.as_deref(),
            Some(now),
            reserved_hash.as_deref(),
        ).await
    }

    /// Capture an authorized payment.
    pub async fn capture(
        &self,
        payment_id: Uuid,
        idempotency_key: Option<String>,
    ) -> Result<Payment, GatewayError> {
        let bank = self.bank.clone();
        self.execute_transition(
            payment_id,
            idempotency_key,
            "capture",
            PaymentState::Authorized,
            PaymentState::Captured,
            true,
            move |bank_ref, amount, bank_key| async move {
                bank.capture(
                    CaptureRequest { authorization_id: bank_ref, amount },
                    Some(&bank_key),
                ).await
            },
            |resp| resp.capture_id.clone(),
        ).await
    }

    /// Void an authorized payment.
    pub async fn void(
        &self,
        payment_id: Uuid,
        idempotency_key: Option<String>,
    ) -> Result<Payment, GatewayError> {
        let bank = self.bank.clone();
        self.execute_transition(
            payment_id,
            idempotency_key,
            "void",
            PaymentState::Authorized,
            PaymentState::Voided,
            false,
            move |bank_ref, _amount, bank_key| async move {
                bank.void(
                    VoidRequest { authorization_id: bank_ref },
                    Some(&bank_key),
                ).await
            },
            |resp| resp.void_id.clone(),
        ).await
    }

    /// Refund a captured payment.
    pub async fn refund(
        &self,
        payment_id: Uuid,
        idempotency_key: Option<String>,
    ) -> Result<Payment, GatewayError> {
        let bank = self.bank.clone();
        self.execute_transition(
            payment_id,
            idempotency_key,
            "refund",
            PaymentState::Captured,
            PaymentState::Refunded,
            false,
            move |bank_ref, amount, bank_key| async move {
                bank.refund(
                    RefundRequest { capture_id: bank_ref, amount },
                    Some(&bank_key),
                ).await
            },
            |resp| resp.refund_id.clone(),
        ).await
    }

    /// Unified transition pipeline for `capture`, `void`, and `refund`.
    #[allow(clippy::too_many_arguments)]
    async fn execute_transition<Resp, F, Fut>(
        &self,
        payment_id: Uuid,
        idempotency_key: Option<String>,
        operation: &str,
        from_state: PaymentState,
        to_state: PaymentState,
        enforce_auth_ttl: bool,
        call_bank: F,
        extract_ref: fn(&Resp) -> String,
    ) -> Result<Payment, GatewayError>
    where
        F: FnOnce(String, i64, String) -> Fut,
        Fut: Future<Output = Result<Resp, BankError>>,
    {
        let (payment, bank_ref, request_hash) = match self
            .prepare_transition(payment_id, idempotency_key.as_deref(), operation, to_state, enforce_auth_ttl)
            .await?
        {
            PreparedTransition::Replay(p) => return Ok(p),
            PreparedTransition::Proceed { payment, bank_ref, request_hash } => (payment, bank_ref, request_hash),
        };

        let bank_key = Uuid::new_v4().to_string();
        // CAS claim: serialize concurrent transitions on this payment before
        // any bank call. Losing the claim means another transition (any
        // operation) is already in flight — reject with 409, no bank call.
        match self
            .repo
            .claim_inflight_cas(payment_id, operation, &bank_key, idempotency_key.as_deref(), from_state)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                self.cleanup_reserved_key(idempotency_key.as_deref()).await;
                return Err(GatewayError::TransitionInProgress(payment_id.to_string()));
            }
            Err(e) => {
                self.cleanup_reserved_key(idempotency_key.as_deref()).await;
                return Err(e);
            }
        }

        let bank_resp = match call_bank(bank_ref, payment.amount_cents, bank_key).await {
            Ok(r) => r,
            Err(e) => {
                self.cleanup_failed_bank_call(payment_id, idempotency_key.as_deref()).await;
                return Err(GatewayError::Bank(e.to_string()));
            }
        };

        self.commit_operation(
            &payment,
            Some(from_state),
            to_state,
            Some(extract_ref(&bank_resp)),
            idempotency_key.as_deref(),
            None,
            request_hash.as_deref(),
        ).await
    }

    /// Fetch the payment once, enforce client idempotency, verify state-machine
    /// legality (and authorization TTL when capturing), and return its bank ref.
    /// Cleans up any newly reserved idempotency key if pre-bank checks fail.
    async fn prepare_transition(
        &self,
        payment_id: Uuid,
        idempotency_key: Option<&str>,
        operation: &str,
        target_state: PaymentState,
        enforce_auth_ttl: bool,
    ) -> Result<PreparedTransition, GatewayError> {
        let payment = self.repo.get_payment(payment_id).await?
            .ok_or_else(|| GatewayError::NotFound(payment_id.to_string()))?;

        let mut reserved_hash: Option<String> = None;
        if let Some(key) = idempotency_key {
            match self.idempotency.check_or_reserve(
                key,
                operation,
                &payment.order_id,
                payment.amount_cents,
                payment.last_four.as_deref().unwrap_or(""),
                Some(payment.id),
            ).await? {
                IdempotencyOutcome::Replay(response_body) => {
                    return Ok(PreparedTransition::Replay(parse_replayed_payment(&response_body)?));
                }
                IdempotencyOutcome::Reserved(hash) => reserved_hash = Some(hash),
            }
        }

        if !StateMachine::allowed(payment.state, target_state) {
            self.cleanup_reserved_key(idempotency_key).await;
            return Err(GatewayError::InvalidTransition {
                from: format!("{:?}", payment.state),
                to: format!("{:?}", target_state),
            });
        }

        if enforce_auth_ttl {
            if let Some(auth_at) = payment.authorized_at {
                if Utc::now().signed_duration_since(auth_at).num_seconds() > AUTH_TTL_SECONDS {
                    self.cleanup_reserved_key(idempotency_key).await;
                    return Err(GatewayError::Bank("authorization expired (exceeded 7-day TTL)".into()));
                }
            }
        }

        let bank_ref = match payment.bank_reference.clone() {
            Some(r) => r,
            None => {
                self.cleanup_reserved_key(idempotency_key).await;
                return Err(GatewayError::Internal(
                    format!("no bank reference for {} payment", operation),
                ));
            }
        };

        Ok(PreparedTransition::Proceed { payment, bank_ref, request_hash: reserved_hash })
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_operation(
        &self,
        payment: &Payment,
        from: Option<PaymentState>,
        to: PaymentState,
        bank_reference: Option<String>,
        idempotency_key: Option<&str>,
        authorized_at: Option<chrono::DateTime<Utc>>,
        request_hash: Option<&str>,
    ) -> Result<Payment, GatewayError> {
        let (updated, response_body) = self.repo.complete_payment_operation(
            payment.id,
            from,
            to,
            bank_reference,
            idempotency_key,
            authorized_at,
        ).await?;

        // Reuse the hash computed at reservation time; no recomputation needed.
        if let (Some(key), Some(body), Some(hash)) = (idempotency_key, &response_body, request_hash) {
            self.idempotency.populate_cache(key, hash, body).await;
        }

        Ok(updated)
    }

    async fn cleanup_reserved_key(&self, idempotency_key: Option<&str>) {
        if let Some(key) = idempotency_key {
            let _ = self.repo.delete_idempotency_key(key).await;
        }
    }

    /// Best-effort transition of a just-created PENDING authorization attempt
    /// to FAILED (bank declined/errored, or a pre-bank write failed before any
    /// bank hold). Frees the one-active-payment-per-order slot and removes the
    /// inflight marker in the same transaction; the reserved client key is
    /// deleted either way so the client may retry with it. If the transition
    /// itself fails (e.g. DB down), falls back to plain cleanup — recovery
    /// will mark the stuck PENDING row FAILED on a later sweep.
    async fn fail_pending_authorize(&self, payment_id: Uuid, idempotency_key: Option<&str>) {
        match self.repo.complete_payment_operation(
            payment_id,
            Some(PaymentState::Pending),
            PaymentState::Failed,
            None,
            None,
            None,
        ).await {
            Ok(_) => self.cleanup_reserved_key(idempotency_key).await,
            Err(_) => self.cleanup_failed_bank_call(payment_id, idempotency_key).await,
        }
    }

    async fn cleanup_failed_bank_call(&self, payment_id: Uuid, idempotency_key: Option<&str>) {
        self.cleanup_reserved_key(idempotency_key).await;
        let _ = self.repo.clear_inflight(payment_id).await;
    }

    pub async fn get(&self, id: Uuid) -> Result<Option<Payment>, GatewayError> {
        self.repo.get_payment(id).await
    }

    pub async fn get_by_order(&self, order_id: &str) -> Result<Option<Payment>, GatewayError> {
        self.repo.get_by_order(order_id).await
    }

    pub async fn list_by_customer(&self, customer_id: &str) -> Result<Vec<Payment>, GatewayError> {
        self.repo.list_by_customer(customer_id).await
    }
}
