# Tradeoffs

## Overview

This payment gateway sits between an order service and a mock bank API on port 8787. It authorizes, captures, voids, and refunds card payments, storing every receipt in Postgres as the source of truth. The bank randomly fails and lags, so the design favors recoverability and consistency over raw latency. Full card numbers and CVVs are never stored; of the card data, only the last-four digits are retained in Postgres (expiry is validated and forwarded transiently with the bank authorize request, but not persisted).

## State machine vs. bank-driven state

The gateway enforces its own state machine (`PENDING → AUTHORIZED → CAPTURED → REFUNDED`, plus `AUTHORIZED → VOIDED` and the internal `PENDING → FAILED` for declined/abandoned authorizations) in pure Rust (`domain/state.rs`), independent of what the bank returns. This is the central tradeoff: we reject any transition the gateway deems illegal even if the bank would allow it. The bank is treated as an untrusted external system that may retry, duplicate, or partially succeed requests. By making the gateway's state machine the source of truth, a buggy or compromised bank cannot corrupt our ledger. The cost is that legitimate bank behavior we haven't anticipated (for example, a bank allowing recapture of a voided payment) is rejected by us, which can cause mismatches requiring manual reconciliation.

## Idempotency keys: client vs. bank separation

Every mutating API call accepts an optional client idempotency key. On receipt, the gateway checks whether the key has already been used; if so, it replays the stored response without touching the bank. We mitigate collision risk by hashing canonical request fields and rejecting a key reuse with a different hash (`IdempotencyConflict`). Keys are persisted in Postgres, so idempotency survives restarts, at the cost of an extra row write per mutation.

Crucially, the gateway decouples client-facing keys from bank-facing keys. Rather than blindly forwarding the client's key to the bank, the gateway always generates a fresh internal UUID for every bank call and stores it in the `inflight` table. This is a deliberate tradeoff:
1. It guarantees that bank calls are always idempotent even when callers omit the client key.
2. It allows background recovery sweeps to safely replay calls to the bank and rely on bank-side deduplication without risking double-charges or relying on the client's original HTTP request.

Two related decisions bound this design. First, the client key is **required for authorize** (optional for capture/void/refund, which target an existing payment): authorize is the only operation that creates a payment, so without a client-supplied key a retry after a timeout cannot be deduplicated. The cost is a stricter client contract — generate one key per logical attempt, persist it, and reuse it on retries. Second, at most one *active* payment per `order_id` is enforced in the database (partial unique index over `PENDING`/`AUTHORIZED`/`CAPTURED`): full attempt history is kept, but `FAILED`/`VOIDED`/`REFUNDED` rows are terminal and free the slot for a new attempt. This catches duplicates the key cannot (missing/fresh key per retry) at the cost of rejecting a second concurrent authorization for the same order with `409`, and of needing the `FAILED` state so declined attempts don't squat on the slot forever. Completed keys are purged after 30 days (recovery sweep), bounding table growth; the tradeoff is that a key reused after purging starts a new logical request instead of replaying the ancient response.

## In-flight records, atomic transactions, and recovery

Before each bank call, the gateway writes an "in-flight" marker (`payment_id`, `attempt`, `started_at`, `operation`, `bank_key`, `client_key`, `locked_until`) to Postgres. After the bank responds, all subsequent writes (updating state, appending state history, setting `authorized_at`, completing client idempotency, and clearing `inflight`) are committed in a single atomic database transaction via `Repository::complete_payment_operation`.

This eliminates partial failure windows where a payment transitioned in state but failed to clear inflight or complete idempotency. If the system crashes mid-operation, the inflight marker survives. The background recovery worker (`services/recovery.rs`) polls for stuck markers older than 5 minutes and resolves them deterministically by replaying the recorded operation (`capture`, `void`, `refund`) against the bank with the saved `bank_key`.

Tradeoff: recovery is eventually consistent, not immediate. A payment can sit in an intermediate state until the next recovery sweep. Sweep interval trades latency of recovery against DB load. We chose a short default interval (30s) because payment correctness matters more than polling cost.

## Retry vs. stop

The bank client retries transient failures (HTTP 500, timeouts, connection errors) with exponential backoff, but stops immediately on permanent failures (declined card, insufficient funds, 4xx). This is the right split for a payment system: retrying a declined card is pointless and can annoy customers or trigger bank fraud rules; retrying a transient blip is usually safe because the gateway's idempotency keys and in-flight markers prevent double-charging. The residual risk is a "timeout after success" case: the bank charged the card but our request timed out, so we retry and potentially double-charge. Idempotency keys on the bank side (if the bank supports them) plus our own idempotency layer mitigate this, but not fully. We accept this small risk because the alternative (never retrying) leaves far more payments stuck.

## Data model and storage

Postgres is the source of truth, with `payments`, `state_history`, `idempotency_keys`, and `inflight` tables. `state_history` appends one row per transition, giving an immutable audit trail. Tradeoff: history grows unbounded and updates require a transaction touching both `payments` and `state_history`. We accept the write cost because auditability and the ability to reconstruct state are non-negotiable for payments. We use SQLx with the `migrate` feature to run the schema on startup; migrations are versioned SQL files.

The `payments.state` column is a Postgres enum (`payment_state`), mirroring the Rust enum. Tradeoff: enums are strict and altering them requires a migration, but they prevent invalid states at the DB level, a valuable defense-in-depth layer.

## What we intentionally do not store

We persist only the last-four digits on the payment record (`CardToken` — PAN, CVV, expiry — exists only transiently for the authorize request to the bank and is never written to Postgres). No PAN, no CVV, no expiry stored. This reduces PCI scope and limits blast radius if the DB is leaked. The tradeoff is we cannot re-present the full card to the bank on recovery; we rely on the bank reference ID returned at authorization for all subsequent capture/void/refund calls. If the bank loses its own record of a reference, we cannot reconstruct the payment from our stored data alone — another argument for treating the bank as authoritative only within our state machine's bounds.

## Out-of-scope decisions

We explicitly do not support partial captures or partial refunds, multiple currencies (USD only), or building the bank mock. These simplify the state machine and the retry/recovery logic substantially. Adding them later would require revising `state.rs` (new states like `PARTIALLY_CAPTURED`), idempotency key granularity (per partial operation), and the recovery worker's reconciliation logic.

## Reconciliation

The gateway treats its own `payments` table as the source of truth and does not perform automated reconciliation against the bank's records. There is no double-entry ledger, no nightly match of gateway state to bank authorizations/captures, and no automated alert when our record diverges from the bank's (for example, a payment marked `AUTHORIZED` here that the bank never recorded, or vice versa). Drift between systems would require manual detection and correction. We accept this gap because building reconciliation against an external, sometimes-unreliable bank API is substantial engineering work; for now, correctness relies on the idempotency layer, recovery worker, and optimistic state machine rather than external verification. This should be added before production use.

## Operational notes

Postgres is required at runtime. The pure state machine is unit-testable without a DB, and the suite also includes `sqlx::test` integration tests against a real Postgres (idempotency replay/conflict, stranded-key reconciliation, stale-authorization voiding) plus authorize/capture/refund flow tests against the bank mock at `localhost:8787` — run with `cargo test --bin Uno` (21 tests). The recovery worker runs as a spawned background task alongside the Axum server. For stuck in-flight replay it already uses a 60-second atomic lease (`claim_inflight`), so two workers cannot replay the same stuck payment simultaneously; however, the stranded-key, stale-authorization, stale-PENDING, and completed-key-purge sweeps have no lease or leader election, so in a multi-replica deployment they could duplicate work (e.g. repeated void attempts, each with a fresh bank key) — leader election for those sweeps remains future work. Normal capture/void/refund transitions, by contrast, are serialized per payment by a compare-and-set inflight claim (expected from-state + 60s lease): the loser is rejected with `409` before any bank call, trading a possible spurious 409 for protection against double bank side-effects from concurrent transitions.

