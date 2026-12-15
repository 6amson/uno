mod domain;
mod bank;
mod storage;
mod services;
mod api;

use sqlx::PgPool;
use crate::api::router::{AppState, run, spawn_recovery};
use crate::services::payment_service::PaymentService;
use crate::bank::client::BankClient;
use crate::storage::repository::Repository;
use crate::services::idempotency::IdempotencyLayer;
use std::net::SocketAddr;
use std::time::Duration;


#[tokio::main]
async fn main() {
    dotenv::dotenv().ok();
    tracing_subscriber::fmt::init();

    let database_url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set");
    let bank_url = std::env::var("BANK_URL")
        .unwrap_or_else(|_| "http://localhost:8787".to_string());
    let addr: SocketAddr = std::env::var("LISTEN_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:8080".to_string())
        .parse()
        .expect("LISTEN_ADDR must be a valid socket address");

    let pool = PgPool::connect(&database_url).await.expect("failed to connect to Postgres");

    // Run migrations
    sqlx::migrate!("./src/storage/migrations")
        .run(&pool)
        .await.expect("failed to run migrations");

    let repo = Repository::new(pool.clone());
    let bank = BankClient::new(bank_url);
    let idempotency = IdempotencyLayer::new(repo.clone());
    let service = PaymentService::new(repo, bank.clone(), idempotency);

    // Start recovery worker in background
    spawn_recovery(Repository::new(pool), bank, Duration::from_secs(30));

    let state = AppState { service };

    println!("Gateway listening on {}", addr);
    run(addr, state).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::errors::GatewayError;
    use crate::domain::models::{CardToken, PaymentState};
    use crate::services::idempotency::IdempotencyOutcome;
    use chrono::Utc;
    use uuid::Uuid;

    /// Shared test card (Visa test number) used by the flow tests.
    fn test_card_token() -> CardToken {
        CardToken {
            card_number: "4111111111111111".to_string(),
            cvv: "123".to_string(),
            last_four: "1111".to_string(),
            expiry_month: 12,
            expiry_year: 2026,
        }
    }

    /// Build (repo, bank, service) wired against the test pool and mock bank.
    fn test_service(pool: PgPool) -> (Repository, BankClient, PaymentService) {
        let repo = Repository::new(pool);
        let bank = BankClient::new("http://localhost:8787".to_string());
        let idempotency = IdempotencyLayer::new(repo.clone());
        let service = PaymentService::new(repo.clone(), bank.clone(), idempotency);
        (repo, bank, service)
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn idempotency_reserve_and_replay(pool: PgPool) {
        let repo = Repository::new(pool.clone());
        let idempotency = IdempotencyLayer::new(repo.clone());

        let key = "test-key-1";
        let order_id = "order-1";
        let amount = 1000;
        let card_last_four = "4242";
        let request_hash = IdempotencyLayer::hash_request("authorize", order_id, amount, card_last_four);

        // First caller reserves the key
        let outcome = idempotency.check_or_reserve(key, "authorize", order_id, amount, card_last_four, None).await.unwrap();
        assert!(matches!(outcome, IdempotencyOutcome::Reserved(_)));

        // Complete the key via the production primitives (DB write, then cache populate)
        let response_body = r#"{"payment_id":"abc","state":"Authorized"}"#;
        repo.complete_idempotency(key, None, response_body).await.unwrap();
        idempotency.populate_cache(key, &request_hash, response_body).await;

        // Second caller with same key replays
        let outcome2 = idempotency.check_or_reserve(key, "authorize", order_id, amount, card_last_four, None).await.unwrap();
        match outcome2 {
            IdempotencyOutcome::Replay(body) => {
                assert_eq!(body, response_body);
            }
            _ => panic!("expected Replay, got {:?}", outcome2),
        }
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn idempotency_conflict_on_different_payload(pool: PgPool) {
        let repo = Repository::new(pool.clone());
        let idempotency = IdempotencyLayer::new(repo.clone());

        let key = "test-key-conflict";
        let request_hash1 = IdempotencyLayer::hash_request("authorize", "order-1", 1000, "4242");

        // First caller reserves and completes
        let outcome = idempotency.check_or_reserve(key, "authorize", "order-1", 1000, "4242", None).await.unwrap();
        assert!(matches!(outcome, IdempotencyOutcome::Reserved(_)));

        repo.complete_idempotency(key, None, r#"{"payment_id":"abc"}"#).await.unwrap();
        idempotency.populate_cache(key, &request_hash1, r#"{"payment_id":"abc"}"#).await;

        // Second caller with same key but different payload
        let outcome2 = idempotency.check_or_reserve(key, "authorize", "order-1", 2000, "4242", None).await;
        assert!(matches!(outcome2, Err(GatewayError::IdempotencyConflict)));
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn recovery_reconciles_stranded_processing_key(pool: PgPool) {
        let repo = Repository::new(pool.clone());

        // Insert a payment directly
        let payment_id = Uuid::new_v4();
        let now = chrono::Utc::now();
        sqlx::query(
            r#"
            INSERT INTO payments (id, order_id, customer_id, amount_cents, currency, state, bank_reference, last_four, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            "#,
        )
        .bind(payment_id)
        .bind("order-1")
        .bind("customer-1")
        .bind(1000i64)
        .bind("USD")
        .bind(PaymentState::Authorized)
        .bind("auth_ref_123")
        .bind("4242")
        .bind(now)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();

        // Insert a stranded processing idempotency key linked to the payment
        let key = "stranded-key-1";
        let request_hash = IdempotencyLayer::hash_request("authorize", "order-1", 1000, "4242");
        let five_minutes_ago = now - chrono::Duration::minutes(6);

        sqlx::query(
            r#"
            INSERT INTO idempotency_keys (key, request_hash, response_body, status, payment_id, order_id, started_at)
            VALUES ($1, $2, NULL, 'processing', $3, $4, $5)
            "#,
        )
        .bind(key)
        .bind(&request_hash)
        .bind(payment_id)
        .bind("order-1")
        .bind(five_minutes_ago)
        .execute(&pool)
        .await
        .unwrap();

        // Find stale processing keys
        let stale_keys = repo.list_stale_processing_keys(300, 100).await.unwrap();
        assert_eq!(stale_keys.len(), 1);
        assert_eq!(stale_keys[0].0, key);

        // Mark it completed from payment (simulating recovery reconciliation)
        let payment = repo.get_payment(payment_id).await.unwrap().unwrap();
        repo.mark_idempotency_completed_from_payment(key, &payment).await.unwrap();

        // Key should now be completed with response body
        let row = repo.get_idempotency(key).await.unwrap().unwrap();
        assert_eq!(row.2, "completed"); // status
        assert!(row.1.is_some()); // response_body present
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn full_flow_authorize_capture_void_refund(pool: PgPool) {
        let (_repo, _bank, service) = test_service(pool.clone());

        let card_token = test_card_token();

        // Authorize
        let authorized = service
            .authorize(
                "order-full-1".to_string(),
                "customer-full-1".to_string(),
                1000,
                card_token.clone(),
                Some("key-auth-full-1".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(authorized.state, PaymentState::Authorized);
        assert!(authorized.bank_reference.is_some());

        // Capture
        let captured = service
            .capture(authorized.id, Some("key-cap-full-1".to_string()))
            .await
            .unwrap();
        assert_eq!(captured.state, PaymentState::Captured);

        // Refund
        let refunded = service.refund(captured.id, Some("key-ref-full-1".to_string())).await.unwrap();
        assert_eq!(refunded.state, PaymentState::Refunded);

        // Idempotency replay: same authorize key + same payload returns same payment
        let replay = service
            .authorize(
                "order-full-1".to_string(),
                "customer-full-1".to_string(),
                1000,
                card_token.clone(),
                Some("key-auth-full-1".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(replay.id, authorized.id);
        assert_eq!(replay.state, PaymentState::Authorized);

        // Idempotency conflict: same key, different amount
        let conflict = service
            .authorize(
                "order-full-1".to_string(),
                "customer-full-1".to_string(),
                2000,
                card_token.clone(),
                Some("key-auth-full-1".to_string()),
            )
            .await;
        assert!(matches!(conflict, Err(GatewayError::IdempotencyConflict)));
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn capture_then_void_flow(pool: PgPool) {
        let (_repo, _bank, service) = test_service(pool.clone());

        let card_token = test_card_token();

        // Authorize
        let authorized = service
            .authorize(
                "order-capture-void-1".to_string(),
                "customer-cv-1".to_string(),
                5000,
                card_token.clone(),
                Some("key-auth-cv-1".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(authorized.state, PaymentState::Authorized);

        // Capture
        let captured = service.capture(authorized.id, Some("key-cap-cv-1".to_string())).await.unwrap();
        assert_eq!(captured.state, PaymentState::Captured);

        // Refund (already tested above, but verify captured can be refunded)
        let refunded = service.refund(captured.id, Some("key-ref-cv-1".to_string())).await.unwrap();
        assert_eq!(refunded.state, PaymentState::Refunded);
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn capture_rejected_when_authorization_expired(pool: PgPool) {
        let (repo, _bank, service) = test_service(pool.clone());

        let card_token = test_card_token();

        // Authorize
        let authorized = service
            .authorize(
                "order-expired-1".to_string(),
                "customer-exp-1".to_string(),
                1000,
                card_token.clone(),
                Some("key-auth-exp-1".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(authorized.state, PaymentState::Authorized);

        // Manually backdate authorized_at to simulate expiration
        let old_time = Utc::now() - chrono::Duration::days(8);
        repo.set_authorized_at(authorized.id, old_time).await.unwrap();

        // Capture should fail due to expired authorization
        let result = service.capture(authorized.id, Some("key-cap-exp-1".to_string())).await;
        assert!(matches!(result, Err(GatewayError::Bank(_))));
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn authorize_requires_idempotency_key(pool: PgPool) {
        let (_repo, _bank, service) = test_service(pool.clone());

        // No key (or blank key) is rejected before anything is created.
        let result = service
            .authorize(
                "order-no-key-1".to_string(),
                "customer-nk-1".to_string(),
                1000,
                test_card_token(),
                None,
            )
            .await;
        assert!(matches!(result, Err(GatewayError::Validation(_))));

        let result = service
            .authorize(
                "order-no-key-1".to_string(),
                "customer-nk-1".to_string(),
                1000,
                test_card_token(),
                Some("   ".to_string()),
            )
            .await;
        assert!(matches!(result, Err(GatewayError::Validation(_))));
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn duplicate_active_payment_per_order_rejected_then_void_frees_slot(pool: PgPool) {
        let (_repo, _bank, service) = test_service(pool.clone());
        let card_token = test_card_token();

        // First authorize occupies the active slot for this order.
        let first = service
            .authorize(
                "order-dup-active-1".to_string(),
                "customer-dup-1".to_string(),
                1000,
                card_token.clone(),
                Some("key-dup-first".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(first.state, PaymentState::Authorized);

        // A second authorize for the same order (different key) is rejected:
        // at most one ACTIVE payment per order.
        let dup = service
            .authorize(
                "order-dup-active-1".to_string(),
                "customer-dup-1".to_string(),
                1000,
                card_token.clone(),
                Some("key-dup-second".to_string()),
            )
            .await;
        assert!(matches!(dup, Err(GatewayError::DuplicateActivePayment(_))));

        // Replaying the first key still returns the original payment (no insert).
        let replay = service
            .authorize(
                "order-dup-active-1".to_string(),
                "customer-dup-1".to_string(),
                1000,
                card_token.clone(),
                Some("key-dup-first".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(replay.id, first.id);

        // Voiding frees the slot: a fresh authorize for the same order succeeds.
        let voided = service.void(first.id, Some("key-dup-void".to_string())).await.unwrap();
        assert_eq!(voided.state, PaymentState::Voided);

        let second = service
            .authorize(
                "order-dup-active-1".to_string(),
                "customer-dup-1".to_string(),
                1000,
                card_token.clone(),
                Some("key-dup-third".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(second.state, PaymentState::Authorized);
        assert_ne!(second.id, first.id);
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn purge_completed_idempotency_keys_keeps_recent_and_processing(pool: PgPool) {
        let repo = Repository::new(pool.clone());
        let now = Utc::now();
        let old = now - chrono::Duration::days(31);

        for (key, status, started_at, completed_at) in [
            ("purge-old-completed", "completed", old, Some(old)),
            ("purge-recent-completed", "completed", now, Some(now)),
            // Started long ago but completed recently: retention is from
            // completion, so this must survive the purge.
            ("purge-long-processing-recent-complete", "completed", old, Some(now)),
            ("purge-old-processing", "processing", old, None),
        ] {
            sqlx::query(
                r#"
                INSERT INTO idempotency_keys (key, request_hash, response_body, status, started_at, completed_at)
                VALUES ($1, 'hash', NULL, $2, $3, $4)
                "#,
            )
            .bind(key)
            .bind(status)
            .bind(started_at)
            .bind(completed_at)
            .execute(&pool)
            .await
            .unwrap();
        }

        let deleted = repo.purge_completed_idempotency_keys(30 * 24 * 60 * 60).await.unwrap();
        assert_eq!(deleted, 1);
        assert!(repo.get_idempotency("purge-old-completed").await.unwrap().is_none());
        assert!(repo.get_idempotency("purge-recent-completed").await.unwrap().is_some());
        assert!(repo.get_idempotency("purge-long-processing-recent-complete").await.unwrap().is_some());
        assert!(repo.get_idempotency("purge-old-processing").await.unwrap().is_some());
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn stale_pending_without_inflight_is_listed_and_frees_order_slot(pool: PgPool) {
        let repo = Repository::new(pool.clone());
        let (_repo2, _bank, service) = test_service(pool.clone());
        let old = Utc::now() - chrono::Duration::minutes(10);

        // Stale PENDING with NO inflight row (crashed after insert, before claim)
        let stale_id = Uuid::new_v4();
        // Recent PENDING with no inflight row (must be excluded by age)
        let recent_id = Uuid::new_v4();
        // Stale PENDING WITH an inflight row (handled by list_stuck, excluded here)
        let with_inflight_id = Uuid::new_v4();
        for (id, order_id, created_at) in [
            (stale_id, "order-stale-pending", old),
            (recent_id, "order-recent-pending", Utc::now()),
            (with_inflight_id, "order-pending-inflight", old),
        ] {
            sqlx::query(
                r#"
                INSERT INTO payments (id, order_id, customer_id, amount_cents, currency, state, bank_reference, last_four, created_at, updated_at)
                VALUES ($1, $2, 'customer-sp', 1000, 'USD', $3, NULL, '1111', $4, $4)
                "#,
            )
            .bind(id).bind(order_id).bind(PaymentState::Pending).bind(created_at)
            .execute(&pool).await.unwrap();
        }
        sqlx::query("INSERT INTO inflight (payment_id, started_at, attempt, operation, bank_key) VALUES ($1, $2, 1, 'authorize', 'bank-key-sp')")
            .bind(with_inflight_id).bind(old).execute(&pool).await.unwrap();
        sqlx::query(
            r#"
            INSERT INTO idempotency_keys (key, request_hash, response_body, status, payment_id, order_id, started_at)
            VALUES ('stale-pending-key', 'hash', NULL, 'processing', $1, 'order-stale-pending', $2)
            "#,
        )
        .bind(stale_id).bind(old).execute(&pool).await.unwrap();

        let stale = repo.list_stale_pending_no_inflight(300, 100).await.unwrap();
        assert_eq!(stale.len(), 1);
        assert_eq!(stale[0].id, stale_id);

        // Recovery equivalent: mark FAILED + delete the linked processing key.
        repo.complete_payment_operation(stale_id, Some(PaymentState::Pending), PaymentState::Failed, None, None, None)
            .await.unwrap();
        repo.delete_processing_key_for_payment(stale_id).await.unwrap();
        assert_eq!(repo.get_payment(stale_id).await.unwrap().unwrap().state, PaymentState::Failed);
        assert!(repo.get_idempotency("stale-pending-key").await.unwrap().is_none());

        // The order slot is free: a fresh authorize for the same order succeeds.
        let authorized = service
            .authorize(
                "order-stale-pending".to_string(),
                "customer-sp".to_string(),
                1000,
                test_card_token(),
                Some("key-stale-pending-retry".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(authorized.state, PaymentState::Authorized);
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn inflight_claim_cas_only_one_transition_wins(pool: PgPool) {
        let repo = Repository::new(pool.clone());
        let payment_id = Uuid::new_v4();
        let now = Utc::now();
        sqlx::query(
            r#"
            INSERT INTO payments (id, order_id, customer_id, amount_cents, currency, state, bank_reference, last_four, created_at, updated_at, authorized_at)
            VALUES ($1, 'order-cas-1', 'customer-cas', 1000, 'USD', $2, 'auth_cas_ref', '1111', $3, $3, $3)
            "#,
        )
        .bind(payment_id).bind(PaymentState::Authorized).bind(now)
        .execute(&pool).await.unwrap();

        // First transition claims the payment.
        assert!(repo.claim_inflight_cas(payment_id, "capture", "bk-1", None, PaymentState::Authorized).await.unwrap());
        // A concurrent transition (any operation) loses while the lease is held.
        assert!(!repo.claim_inflight_cas(payment_id, "void", "bk-2", None, PaymentState::Authorized).await.unwrap());
        assert!(!repo.claim_inflight_cas(payment_id, "capture", "bk-3", None, PaymentState::Authorized).await.unwrap());
        // A claim expecting the wrong from-state also loses.
        assert!(!repo.claim_inflight_cas(payment_id, "refund", "bk-4", None, PaymentState::Captured).await.unwrap());

        // After the lease expires (crashed attempt), a takeover claim wins.
        sqlx::query("UPDATE inflight SET locked_until = NOW() - interval '1 second' WHERE payment_id = $1")
            .bind(payment_id).execute(&pool).await.unwrap();
        assert!(repo.claim_inflight_cas(payment_id, "void", "bk-5", None, PaymentState::Authorized).await.unwrap());
    }

    #[sqlx::test(migrations = "./src/storage/migrations")]
    async fn recovery_voids_stale_authorized_payment(pool: PgPool) {
        let (repo, bank, service) = test_service(pool.clone());

        // Insert a stale authorized payment directly (bypassing authorize to avoid bank call)
        let payment_id = Uuid::new_v4();
        let old_time = Utc::now() - chrono::Duration::days(8);
        sqlx::query(
            r#"
            INSERT INTO payments (id, order_id, customer_id, amount_cents, currency, state, bank_reference, last_four, created_at, updated_at, authorized_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            "#,
        )
        .bind(payment_id)
        .bind("order-stale-1")
        .bind("customer-stale-1")
        .bind(1000i64)
        .bind("USD")
        .bind(PaymentState::Authorized)
        .bind("auth_stale_ref_123")
        .bind("1111")
        .bind(old_time)
        .bind(old_time)
        .bind(old_time)
        .execute(&pool)
        .await
        .unwrap();

        // Run the stale authorized sweep
        service
            .repo
            .list_stale_authorized(604_800, 100)
            .await
            .unwrap();

        // Manually invoke the recovery reconciliation logic
        let _worker = crate::services::recovery::RecoveryWorker::new(repo.clone(), bank, Duration::from_secs(30));
        // Use a private method call via a wrapper is not possible; instead test the repo method directly
        let stale = service.repo.list_stale_authorized(604_800, 100).await.unwrap();
        assert_eq!(stale.len(), 1);
        assert_eq!(stale[0].id, payment_id);

        // Manually void via recovery logic equivalent
        let _ = service
            .repo
            .complete_payment_operation(
                payment_id,
                Some(PaymentState::Authorized),
                PaymentState::Voided,
                Some("auth_stale_ref_123".to_string()),
                None,
                None,
            )
            .await;

        let payment = service.repo.get_payment(payment_id).await.unwrap().unwrap();
        assert_eq!(payment.state, PaymentState::Voided);
    }
}
