# Architecture — Uno Payment Gateway

This document describes the internal design, component boundaries, data flow, and key
engineering decisions made for the Uno payment gateway.

**Repository:** https://github.com/6amson/uno

## Related Documents

- [README](README.md) — run instructions, endpoints, quick start
- [Features](FEATURES.md) — all implemented features, what's not implemented, testing, configuration

## 1. High-Level Overview

Uno is a Rust (Axum + SQLx + Tokio) payment gateway that sits between a merchant
front-end and a mock bank API (`localhost:8787`). It handles the full card payment
lifecycle: authorize → capture → void → refund, with idempotency, optimistic state
transitions, in-flight crash recovery, and authorization TTL sweeps.

The service is stateless except for Postgres, which is the source of truth for
payments, idempotency keys, in-flight markers, and state history.

### External Dependencies

| Component | Location | Notes |
|-----------|----------|-------|
| Uno Gateway | https://github.com/6amson/uno | This repository |
| Mock Bank API | https://github.com/benx421/payment-gateway/tree/main/bank | External dependency |
| Postgres | `DATABASE_URL` | Required, configured via env var |

The mock bank API is **external infrastructure** your gateway talks to over HTTP.
It is **not** part of this repository and is **not** versioned here. It provides:
- `POST /api/v1/authorizations`, `/api/v1/captures`, `/api/v1/voids`, `/api/v1/refunds`
- `GET` endpoints for each resource
- `Idempotency-Key` header requirement on all POSTs
- Chaos failures (~5% random 500s, 100-2000ms latency)
- 7-day authorization expiry

See `FEATURES.md` for full bank API endpoint details and test card numbers.

## 2. Module Structure

```
src/
├── main.rs             — Entry point. Wire-up, migrations, service construction,
│                         recovery worker spawn, HTTP server start.
├── domain/
│   ├── models.rs       — Payment, StateHistory, CardToken (SQLx FromRow types)
│   ├── errors.rs       — GatewayError enum (InvalidTransition, NotFound,
│   │                   IdempotencyConflict, Bank, Storage, Validation, Internal)
│   ├── state.rs        — Pure state machine (Pending → Authorized → Captured → Refunded,
│   │                   Authorized → Voided). No I/O.
│   └── mod.rs
├── bank/
│   ├── client.rs       — BankClient. HTTP client to mock bank. Retry logic,
│   │                     Idempotency-Key header forwarding, 4xx→Permanent,
│   │                     5xx/408→Transient with backoff.
│   └── mod.rs
├── storage/
│   ├── mod.rs
│   ├── repository.rs   — Repository. All SQL queries: payments, idempotency_keys,
│   │                   inflight, state_history. Batch queries for recovery sweeps.
│   │                   Provides `link_idempotency_to_payment` (link a reserved key to
│   │                   its payment after creation) and `complete_payment_operation`
│   │                   for atomic post-bank writes.
│   └── migrations/
│       ├── 0001_init.sql            — payments, state_history, idempotency_keys,
│       │                            inflight tables
│       ├── 0002_idempotency_status.sql — status column on idempotency_keys
│       ├── 0003_idempotency_payment_link.sql — payment_id, order_id, started_at
│       │                            on idempotency_keys
│       ├── 0004_payment_state_enum.sql — payment_state PostgreSQL enum type
│       ├── 0005_authorized_at.sql   — authorized_at column on payments
│       ├── 0006_inflight_operation.sql — operation and bank_key columns on inflight
│       ├── 0007_idempotency_operation_and_inflight_lease.sql — operation on
│       │                            idempotency_keys; locked_until & client_key
│       │                            on inflight
│       ├── 0008_failed_state.sql    — FAILED value on payment_state enum
│       ├── 0009_one_active_payment_per_order.sql — dedupe older active rows
│       │                            to FAILED; partial unique index (one
│       │                            PENDING/AUTHORIZED/CAPTURED per order_id)
│       └── 0010_idempotency_completed_at.sql — completed_at on
│                                    idempotency_keys (retention from completion)
└── services/
    ├── mod.rs
    ├── payment_service.rs   — Core business logic. Authorize, capture, void, refund.
    │                          Client idempotency check, internal bank key generation,
    │                          atomic post-bank transaction completion.
    ├── idempotency.rs       — IdempotencyLayer. Atomic key reservation via
    │                          INSERT ... ON CONFLICT DO NOTHING. Poll-for-complete
    │                          for concurrent retries. Memory cache (bounded-size
    │                          eviction, no recency tracking) with Postgres as
    │                          source of truth.
    └── recovery.rs          — RecoveryWorker. Background loop. Recovers stuck
    │                          inflight payments via deterministic bank replay,
    │                          stranded processing idempotency keys, and stale
    │                          authorized payments (TTL void sweep).
    │                          Runs every N seconds (default 30s).
└── api/
    ├── handlers.rs        — Axum route handlers. JSON request/response.
    │                        Error bodies returned as JSON.
    ├── router.rs          — Route registration + Swagger UI (/docs) + OpenAPI spec
    │                        (/openapi.json).
    └── mod.rs
```

## 3. Data Flow

### Authorize

```
Client → POST /payments/authorize (JSON body, optional Idempotency-Key header)
  │
  ▼
PaymentService::authorize
  │
  ├─► Client Idempotency: IdempotencyLayer::check_or_reserve(client_key, "authorize", order_id, amount, last_four, None)
  │     │     (payment_id=None: the payment row does not exist yet, so linking it here
  │     │      would violate the idempotency_keys.payment_id foreign key)
  │     ├─ Memory cache hit (completed, not expired) → Replay cached response
  │     ├─ Memory cache miss → Postgres INSERT ... ON CONFLICT DO NOTHING
  │     │     ├─ Won race → Reserved → proceed
  │     │     └─ Lost race → Poll Postgres every 100ms (max 5s) until completed
  │     │           or conflict (different request hash); if the owner released
  │     │           the key, re-reserve it; if still processing after ~5s, timeout error
  │     └─ Return Reserved or Replay(body)
  │
  ├─ If Reserved:
  │     ├─ INSERT payments (state=PENDING, bank_reference=NULL)
  │     ├─ link_idempotency_to_payment(client_key, id) — link the reserved key to
  │     │     the now-existing payment, before the bank call (improves recovery precision)
  │     ├─ Generate internal bank_key = Uuid::new_v4()
  │     ├─ claim_inflight_upsert(id, "authorize", bank_key, client_key) — record operation & bank key
  │     ├─ BankClient::authorize(..., bank_key) → bank API
  │     │     ├─ Success → complete_payment_operation(...) [BEGIN TX]
  │     │     │     ├─ UPDATE payments SET state='AUTHORIZED', bank_reference=auth_id
  │     │     │     ├─ INSERT state_history
  │     │     │     ├─ UPDATE payments SET authorized_at=now
  │     │     │     ├─ UPDATE idempotency_keys SET status='completed', response_body=..., payment_id=id WHERE key=... AND status='processing'
  │     │     │     ├─ DELETE FROM inflight WHERE payment_id=id
  │     │     │     └─ [COMMIT TX]
  │     │     │     └─ populate_cache(client_key, hash, response_body)
  │     │     │     └─ Return Payment(Authorized)
  │     │     └─ BankError → transition PENDING→FAILED (tx clears inflight) + delete_idempotency_key(client_key)
  │     │           → Return GatewayError::Bank (500 to client)
  │
  └─ Return JSON response to client
```

### Capture / Void / Refund

Same unified pattern (`prepare_transition` → bank call → `commit_operation`):
1. Fetch the payment (404 if missing).
2. Client idempotency check/reserve (if key provided) with `Some(payment.id)` — the payment row already exists, so the FK is satisfied. A replay short-circuits here, before the state guard.
3. State machine guard (`StateMachine::allowed`), capture TTL check, and bank-reference presence. On any of these failures the newly reserved key is deleted immediately (it is not left stranded for recovery).
4. Generate fresh internal `bank_key = Uuid::new_v4()`.
5. `claim_inflight_upsert(id, operation, bank_key, client_key)`.
6. Call bank with `bank_key`.
7. Atomic post-bank transaction: `complete_payment_operation` (state transition, audit row, complete client idempotency key, delete inflight marker).
8. Populate memory cache for client replays.

**Capture** guard: `AUTHORIZED → CAPTURED`, plus authorization TTL check (7 days).
**Void** guard: `AUTHORIZED → VOIDED`.
**Refund** guard: `CAPTURED → REFUNDED`.

## 4. Idempotency Design

### The Problem
Retries (client-side, load balancer, or network) can hit the gateway multiple
times for the same logical payment. Without idempotency, each retry creates a new
payment and debits the customer multiple times.

Furthermore, if the gateway blindly forwards the client's idempotency key to the
bank, two problems arise:
1. **The client key is optional**: If omitted, bank calls would have no idempotency key,
   making recovery replays impossible without risking duplicate bank actions.
2. **Key scope leakage**: Internal retries/replays should be decoupled from client request lifecycles.

### Dual-Key Architecture

Uno cleanly separates client-facing and bank-facing idempotency:

| Key | Issuer | Storage | Purpose | Required? |
|---|---|---|---|---|
| **Client Key** | Merchant / Client | `idempotency_keys` table | Gateway-level deduplication and response caching | **Required for authorize**, optional capture/void/refund |
| **Bank Key** | Gateway (internal UUID) | `inflight` table (`bank_key`) | Bank-level deduplication and safe crash recovery replay | **Always generated** |

### Solution: Atomic Key Reservation

`idempotency_keys` table (full schema: §9 below): `key` PK, `request_hash`,
`response_body` (`NULL` while `processing`), `status`
(`processing`|`completed`), `payment_id` FK → `payments(id)`, `order_id`,
`started_at`, and `operation` (`authorize`|`capture`|`void`|`refund`).

For `authorize`, the key is reserved with `payment_id = NULL` (the payment row
does not exist yet) and linked to the payment immediately after the `PENDING`
row is inserted, via `link_idempotency_to_payment`. For capture/void/refund the
payment already exists, so `payment_id` is set at reservation time.

`check_or_reserve(key, operation, order_id, amount_cents, card_last_four, payment_id)`:

1. **Memory fast path**: Check `HashMap` in memory for completed entries (TTL 30 min).
2. **Atomic reserve**: `INSERT ... ON CONFLICT DO NOTHING`. If 1 row inserted → caller
   owns the key (`Reserved`). If 0 rows → another caller owns it.
3. **Loser poll**: Poll Postgres every 100ms (max ~5s). When status becomes `completed`,
   return cached `response_body`. If stored `request_hash` ≠ current hash →
   `IdempotencyConflict` (the hash includes `operation`, so reusing a key across
   operations is also a conflict). If the previous owner released the reservation
   (row deleted), the loser re-reserves and may win. If the key is still
   `processing` after ~5s, return an internal timeout error — conflict is only
   reported once the first request has completed.

### Why a `status` column?

Without `processing`/`completed` status, a crashed worker that had already called
the bank but not yet written the response body would leave the key in limbo.
Retries would either block forever or create duplicate payments. The `status`
column lets the recovery worker distinguish "in progress" from "done".

### Atomic Post-Bank Commit & Crash Windows

Previously, database updates after a bank call were performed sequentially across
separate database roundtrips (`update_state` → `complete_idempotency` → `clear_inflight`),
creating failure windows where a crash could leave state inconsistent.

All post-bank modifications are now merged into a **single atomic transaction**
via `Repository::complete_payment_operation`:
```sql
BEGIN;
  -- 1. Advance state & check optimistic lock
  UPDATE payments SET state = $2, bank_reference = $3, updated_at = NOW() WHERE id = $1 AND state = $4;
  -- 2. Append immutable audit history
  INSERT INTO state_history (id, payment_id, from_state, to_state, bank_reference, created_at) VALUES (...);
  -- 3. Set authorized_at (if authorize)
  UPDATE payments SET authorized_at = $2 WHERE id = $1;
  -- 4. Mark client idempotency key completed (if key supplied)
  UPDATE idempotency_keys SET response_body = $2, status = 'completed', payment_id = $3 WHERE key = $1;
  -- 5. Delete in-flight marker
  DELETE FROM inflight WHERE payment_id = $1;
COMMIT;
```

This reduces the post-bank crash window to a single clean binary:

| Crash point | State in DB | Recovery Action |
|-------------|-------------|-----------------|
| Before bank call | Inflight set (`operation`, `bank_key`), payment unchanged | Recovery sees stuck inflight marker, replays or clears marker safely. Exception: a stuck `PENDING` authorize cannot be replayed (no card details are stored) — recovery marks it `FAILED` (logged with `bank_key` for manual reconciliation), clearing the marker and freeing the order slot |
| During bank call / Before DB commit | Payment unchanged, inflight marker intact with `bank_key` | For capture/void/refund, recovery re-issues the bank operation with `bank_key`. The bank deduplicates and returns the original result; recovery then commits the atomic transaction. (Same `PENDING` authorize exception as above.) |
| After DB commit | Payment updated, idempotency completed, inflight cleared | Request succeeded completely; client retry immediately gets cached response. |

## 5. State Machine

Defined in `src/domain/state.rs`. Pure, no I/O.

```
PENDING  → AUTHORIZED   (authorize)
AUTHORIZED → CAPTURED   (capture)
CAPTURED  → REFUNDED    (refund)
AUTHORIZED → VOIDED     (void)
PENDING  → FAILED       (authorize bank failure / stuck recovery)
```

All other transitions return `GatewayError::InvalidTransition`.
`FAILED`/`VOIDED`/`REFUNDED` are terminal and free the
one-active-payment-per-order slot (partial unique index, migration 0009);
`PENDING`/`AUTHORIZED`/`CAPTURED` are *active*.

### Why a pure state machine?

- Testable without a database (unit tests in `state.rs`)
- Easy to reason about legal transitions
- Guards against double-capture, refund-before-capture, etc.

## 6. In-Flight Markers & Crash Recovery

`inflight` table:
```sql
payment_id UUID PRIMARY KEY REFERENCES payments(id),
started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
attempt INT NOT NULL DEFAULT 1,
operation TEXT,       -- 'authorize' | 'capture' | 'void' | 'refund'
bank_key TEXT,        -- internal bank idempotency UUID
locked_until TIMESTAMPTZ, -- lease expiry for concurrent worker exclusion
client_key TEXT       -- optional client Idempotency-Key for atomic recovery completion
```

Set via `claim_inflight_upsert(id, operation, bank_key, client_key)` before every bank call.
Cleared automatically during `complete_payment_operation` or error handlers.

`RecoveryWorker` runs every 30 seconds (configurable via `Duration`):

1. `list_stuck(300)` — payments in any state with an inflight marker older than 5 minutes
   and no active lease (`locked_until IS NULL OR locked_until < NOW()`).
2. Atomically acquire a 60s lease via `claim_inflight(id, 60)` (`WHERE locked_until IS NULL OR locked_until < NOW()`).
3. **Deterministic Replay via Bank Deduplication**:
   - `PENDING` → can't re-authorize (no full card details stored). Marked `FAILED` (terminal; `bank_key` logged for review), inflight marker cleared by the transition transaction, stranded client key deleted.
   - `AUTHORIZED` + `operation="capture"` → replay `bank.capture(..., bank_key)`. Bank deduplicates. If success, apply atomic `complete_payment_operation` (including `client_key` if set) to transition to `CAPTURED`. On permanent bank rejection, clear the inflight marker and delete the client key; on transient error, leave the marker for retry after the lease expires.
   - `AUTHORIZED` + `operation="void"` → replay `bank.void(..., bank_key)`. Bank deduplicates. If success, transition to `VOIDED`. On permanent bank rejection, mark `VOIDED` locally; on transient error, leave for retry after lease expiry.
   - `CAPTURED` + `operation="refund"` → replay `bank.refund(..., bank_key)`. Bank deduplicates. If success, transition to `REFUNDED`. On permanent bank rejection, clear the inflight marker and delete the client key; on transient error, leave for retry after lease expiry.
   - Terminal or unrecognized states → clear inflight marker.
4. `fail_stale_pending_payments()` — find `PENDING` payments older than 5 minutes
   with **no** inflight row (crashed before the marker was written — invisible
   to `list_stuck`, but squatting on the active slot): mark `FAILED` and delete
   the linked `processing` idempotency key.
5. `reconcile_stale_idempotency_keys()` — find `processing` idempotency keys
   older than 5 minutes, in batches of 100. Verifies whether the key's `operation`
   actually reached its target state on the linked payment (looked up by
   `payment_id`, falling back to `order_id` when `payment_id` is `NULL`): if so,
   marks the key `completed` with serialized payment; otherwise deletes the key
   so a safe retry can proceed.
6. `reconcile_stale_authorized_payments()` — find `AUTHORIZED` payments older
   than 7 days (`authorized_at < NOW() - 7d`), in batches of 100. Attempt bank
   void with a fresh internal UUID key. On success → `VOIDED` via `complete_payment_operation`.
   On permanent bank rejection (or missing `bank_reference`) → mark `VOIDED` locally.
   On transient bank error → log and leave for next sweep.
7. Purge `completed` idempotency keys completed more than 30 days ago
   (`purge_completed_idempotency_keys`) — the retention bound for replay;
   afterwards a client key may be reused.

> Exhaustive per-operation recovery outcomes (permanent vs transient, per
> state/operation): `FEATURES.md` §4 is canonical for recovery behaviour;
> this section covers the design/lease rationale.

## 7. Authorization Expiry

Card network authorizations typically expire after 7 days. Uno enforces this at
the gateway level:

- `authorized_at` column on `payments` (set during authorize).
- Capture rejects with `BankError` if `authorized_at < NOW() - 7 days`.
- Recovery worker sweeps stale `AUTHORIZED` payments every cycle and voids them
  at the bank.

This prevents stale authorizations from being captured days or weeks later when
the bank would have already released the hold.

## 8. Bank API Integration

`BankClient` in `src/bank/client.rs`:

- Base URL configurable via `BANK_URL` env (default `http://localhost:8787`).
- Endpoints: `/api/v1/authorizations`, `/api/v1/captures`, `/api/v1/voids`,
  `/api/v1/refunds`.
- All POST endpoints require `Idempotency-Key` header (generated internally by gateway as a UUID for bank deduplication).
- Retry logic: HTTP 5xx or 408 → transient, retry with exponential backoff
  (`100ms · 2^attempt`, up to 4 attempts). HTTP 4xx → permanent, no retry.
- Bank responses are parsed into typed structs (`AuthorizeResponse`,
  `CaptureResponse`, `VoidResponse`, `RefundResponse`).
- Bank errors (4xx with `{"error": "...", "message": "..."}` body) are returned
  internally as `BankError::Permanent` with HTTP status and body text included;
  at the HTTP layer the service flattens any `BankError` to `GatewayError::Bank`
  (502), preserving the status/body only in the error string. The recovery
  worker does match on `BankError::Permanent` vs transient directly.

## 9. Database Schema

### `payments`
```sql
id UUID PRIMARY KEY,
order_id TEXT NOT NULL,   -- globally unique merchant order namespace (active-slot index keys on this alone, not per-customer)
customer_id TEXT NOT NULL,
amount_cents BIGINT NOT NULL,
currency TEXT NOT NULL DEFAULT 'USD',
state payment_state NOT NULL DEFAULT 'PENDING',  -- payment_state enum
bank_reference TEXT,
last_four TEXT,
created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
authorized_at TIMESTAMPTZ            -- set on authorize, NULL otherwise
```

### `state_history`
Audit trail. One row per state transition. Includes `from_state`, `to_state`,
`bank_reference`, `created_at`.

### `idempotency_keys`
```sql
key TEXT PRIMARY KEY,
request_hash TEXT NOT NULL,
response_body TEXT NULL,
status TEXT NOT NULL DEFAULT 'processing',  -- 'processing' | 'completed'
payment_id UUID REFERENCES payments(id),
order_id TEXT,
started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
operation TEXT                              -- 'authorize' | 'capture' | 'void' | 'refund'
```

### `inflight`
```sql
payment_id UUID PRIMARY KEY REFERENCES payments(id),
started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
attempt INT NOT NULL DEFAULT 1,
operation TEXT,          -- 'authorize' | 'capture' | 'void' | 'refund'
bank_key TEXT,           -- internal bank idempotency UUID
locked_until TIMESTAMPTZ,-- recovery worker lease expiry
client_key TEXT          -- optional client Idempotency-Key
```

### Indexes
- `payments(order_id)`, `payments(customer_id)`, `payments(state)`
- `payments(authorized_at) WHERE state = 'AUTHORIZED'` (partial, for sweep)
- `idempotency_keys(status, started_at)` (for stale key sweep)
- `idempotency_keys(order_id)` (for recovery lookup by order)
- `payments(order_id) WHERE state IN ('PENDING','AUTHORIZED','CAPTURED')` — **unique partial index**: at most one active payment per order (migration 0009)

## 10. HTTP API

Canonical endpoint table (method, path, body, headers): `FEATURES.md` §8.
Live spec: `GET /openapi.json` (generated by utoipa from the handler
annotations/DTOs in `src/api/handlers.rs` — single source of truth) and
`GET /docs` (Swagger UI). Routes are registered in `src/api/router.rs` via
`OpenApiRouter::routes!`, which consumes those same annotations — registration
and spec cannot drift.

`Idempotency-Key` header: **required for authorize**, optional for capture/void/refund. Replays return the original response snapshot — use `GET /payments/{id}` for current state.

All error responses return JSON: `{"error": "<message>"}`.

## 11. Configuration

Environment variables:
- `DATABASE_URL` — Postgres connection string (required)
- `BANK_URL` — Mock bank base URL (default: `http://localhost:8787`)
- `LISTEN_ADDR` — HTTP listen address (default: `0.0.0.0:8080`)

`dotenv` is loaded at startup, so a `.env` file in the project root works.

## 12. Testing

- Unit tests: `cargo test --bin Uno` (state machine, idempotency hash —
  deterministic, differs by operation/amount/card/order, 64 hex chars)
- Integration tests: `sqlx::test` against a real Postgres database
  (`DATABASE_URL` must point to a test database). Tests cover full flows
  (authorize → capture → refund), idempotency reserve/replay/conflict,
  capture rejection on expired authorization, recovery reconciliation of
  stranded `processing` keys, recovery voiding of stale authorized payments,
  authorize-without-key rejection, duplicate-active-payment rejection (and
  void freeing the slot), completed-key purge retention, stale-PENDING-without-inflight
  listing/slot freeing, and the inflight CAS claim (one transition wins).

The authorize/capture/refund flow tests run against the live mock bank at
`localhost:8787`; the remaining integration tests do not call the bank.

## 13. Tradeoffs

See [`TRADEOFFS.md`](TRADEOFFS.md) for the detailed tradeoff analysis
(idempotency, recovery consistency, sweep intervals, state machine, data
model, and reconciliation gaps). This document intentionally does not
restate it.
