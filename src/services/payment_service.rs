use crate::domain::models::{Payment, CardToken, PaymentState};
use crate::domain::errors::GatewayError;
use crate::domain::state::StateMachine;
use crate::storage::repository::Repository;
use crate::bank::client::{BankClient, AuthorizeRequest, CaptureRequest, VoidRequest, RefundRequest};
use crate::services::idempotency::{IdempotencyLayer, IdempotencyOutcome};
use uuid::Uuid;
use chrono::Utc;

/// Maximum age of an authorization before capture is rejected locally (7 days).
pub const AUTH_TTL_SECONDS: i64 = 604_800;

enum PreparedTransition {
    Replay(Payment),
    Proceed { payment: Payment, bank_ref: String },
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

    /// Authorize a payment: validate idempotency, write PENDING receipt,
    /// call bank, then atomically transition PENDING → AUTHORIZED, store bank
    /// reference, record authorized_at, complete the client idempotency key,
    /// and clear the inflight marker — all in a single transaction.
    pub async fn authorize(
        &self,
        order_id: String,
        customer_id: String,
        amount_cents: i64,
        card_token: CardToken,
        idempotency_key: Option<String>,
    ) -> Result<Payment, GatewayError> {
        let id = Uuid::new_v4();

        // ── Client-facing idempotency check ──────────────────────────────────
        if let Some(key) = &idempotency_key {
            match self.idempotency.check_or_reserve(
                key, "authorize", &order_id, amount_cents, &card_token.last_four, Some(id),
            ).await? {
                IdempotencyOutcome::Replay(response_body) => {
                    let replay: Payment = serde_json::from_str(&response_body)
                        .map_err(|e| GatewayError::Internal(format!("bad cached response: {}", e)))?;
                    return Ok(replay);
                }
                IdempotencyOutcome::Reserved => {}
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

        // ── Generate internal bank key and mark in-flight ─────────────────
        let bank_key = Uuid::new_v4().to_string();
        if let Err(e) = self
            .repo
            .claim_inflight_upsert(id, "authorize", &bank_key, idempotency_key.as_deref())
            .await
        {
            self.cleanup_reserved_key(idempotency_key.as_deref()).await;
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
                self.cleanup_failed_bank_call(id, idempotency_key.as_deref()).await;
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
            "authorize",
        ).await
    }

    /// Capture an authorized payment.
    pub async fn capture(
        &self,
        payment_id: Uuid,
        idempotency_key: Option<String>,
    ) -> Result<Payment, GatewayError> {
        let (payment, bank_ref) = match self
            .prepare_transition(payment_id, idempotency_key.as_deref(), "capture", PaymentState::Captured, true)
            .await?
        {
            PreparedTransition::Replay(p) => return Ok(p),
            PreparedTransition::Proceed { payment, bank_ref } => (payment, bank_ref),
        };

        let bank_key = Uuid::new_v4().to_string();
        if let Err(e) = self
            .repo
            .claim_inflight_upsert(payment_id, "capture", &bank_key, idempotency_key.as_deref())
            .await
        {
            self.cleanup_reserved_key(idempotency_key.as_deref()).await;
            return Err(e);
        }

        let bank_resp = match self.bank.capture(
            CaptureRequest { authorization_id: bank_ref, amount: payment.amount_cents },
            Some(&bank_key),
        ).await {
            Ok(r) => r,
            Err(e) => {
                self.cleanup_failed_bank_call(payment_id, idempotency_key.as_deref()).await;
                return Err(GatewayError::Bank(e.to_string()));
            }
        };

        self.commit_operation(
            &payment,
            Some(PaymentState::Authorized),
            PaymentState::Captured,
            Some(bank_resp.capture_id),
            idempotency_key.as_deref(),
            None,
            "capture",
        ).await
    }

    /// Void an authorized payment.
    pub async fn void(
        &self,
        payment_id: Uuid,
        idempotency_key: Option<String>,
    ) -> Result<Payment, GatewayError> {
        let (payment, bank_ref) = match self
            .prepare_transition(payment_id, idempotency_key.as_deref(), "void", PaymentState::Voided, false)
            .await?
        {
            PreparedTransition::Replay(p) => return Ok(p),
            PreparedTransition::Proceed { payment, bank_ref } => (payment, bank_ref),
        };

        let bank_key = Uuid::new_v4().to_string();
        if let Err(e) = self
            .repo
            .claim_inflight_upsert(payment_id, "void", &bank_key, idempotency_key.as_deref())
            .await
        {
            self.cleanup_reserved_key(idempotency_key.as_deref()).await;
            return Err(e);
        }

        let bank_resp = match self.bank.void(
            VoidRequest { authorization_id: bank_ref },
            Some(&bank_key),
        ).await {
            Ok(r) => r,
            Err(e) => {
                self.cleanup_failed_bank_call(payment_id, idempotency_key.as_deref()).await;
                return Err(GatewayError::Bank(e.to_string()));
            }
        };

        self.commit_operation(
            &payment,
            Some(PaymentState::Authorized),
            PaymentState::Voided,
            Some(bank_resp.void_id),
            idempotency_key.as_deref(),
            None,
            "void",
        ).await
    }

    /// Refund a captured payment.
    pub async fn refund(
        &self,
        payment_id: Uuid,
        idempotency_key: Option<String>,
    ) -> Result<Payment, GatewayError> {
        let (payment, bank_ref) = match self
            .prepare_transition(payment_id, idempotency_key.as_deref(), "refund", PaymentState::Refunded, false)
            .await?
        {
            PreparedTransition::Replay(p) => return Ok(p),
            PreparedTransition::Proceed { payment, bank_ref } => (payment, bank_ref),
        };

        let bank_key = Uuid::new_v4().to_string();
        if let Err(e) = self
            .repo
            .claim_inflight_upsert(payment_id, "refund", &bank_key, idempotency_key.as_deref())
            .await
        {
            self.cleanup_reserved_key(idempotency_key.as_deref()).await;
            return Err(e);
        }

        let bank_resp = match self.bank.refund(
            RefundRequest { capture_id: bank_ref, amount: payment.amount_cents },
            Some(&bank_key),
        ).await {
            Ok(r) => r,
            Err(e) => {
                self.cleanup_failed_bank_call(payment_id, idempotency_key.as_deref()).await;
                return Err(GatewayError::Bank(e.to_string()));
            }
        };

        self.commit_operation(
            &payment,
            Some(PaymentState::Captured),
            PaymentState::Refunded,
            Some(bank_resp.refund_id),
            idempotency_key.as_deref(),
            None,
            "refund",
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
                    let replay: Payment = serde_json::from_str(&response_body)
                        .map_err(|e| GatewayError::Internal(format!("bad cached response: {}", e)))?;
                    return Ok(PreparedTransition::Replay(replay));
                }
                IdempotencyOutcome::Reserved => {}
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

        Ok(PreparedTransition::Proceed { payment, bank_ref })
    }

    async fn commit_operation(
        &self,
        payment: &Payment,
        from: Option<PaymentState>,
        to: PaymentState,
        bank_reference: Option<String>,
        idempotency_key: Option<&str>,
        authorized_at: Option<chrono::DateTime<Utc>>,
        operation: &str,
    ) -> Result<Payment, GatewayError> {
        let (updated, response_body) = self.repo.complete_payment_operation(
            payment.id,
            from,
            to,
            bank_reference,
            idempotency_key,
            authorized_at,
        ).await?;

        if let (Some(key), Some(body)) = (idempotency_key, &response_body) {
            let request_hash = IdempotencyLayer::hash_request(
                operation,
                &payment.order_id,
                payment.amount_cents,
                payment.last_four.as_deref().unwrap_or(""),
            );
            self.idempotency.populate_cache(key, &request_hash, body).await;
        }

        Ok(updated)
    }

    async fn cleanup_reserved_key(&self, idempotency_key: Option<&str>) {
        if let Some(key) = idempotency_key {
            let _ = self.repo.delete_idempotency_key(key).await;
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
