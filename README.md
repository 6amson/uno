# Uno — Payment Gateway

A Rust payment gateway with idempotency, state machine transitions, in-flight markers, and crash recovery.

**Repository:** https://github.com/6amson/uno

**Mock Bank API:** https://github.com/benx421/payment-gateway/tree/main/bank

## Documentation

- [Architecture & Design Decisions](ARCHITECTURE.md) — system design, data flow, module boundaries, database schema, HTTP API
- [Features](FEATURES.md) — all implemented features, what's not implemented, testing, configuration

## Stack

- Rust 2024, Axum, SQLx (Postgres), Tokio, Serde, SHA-2
- Mock bank API on `localhost:8787` (external dependency)

## Run

```bash
DATABASE_URL=postgres://user:pass@localhost:5432/uno \
BANK_URL=http://localhost:8787 \
LISTEN_ADDR=0.0.0.0:8080 \
cargo run
```

Migrations run automatically on startup.

## Endpoints

| Method | Path | Body / Headers | Description |
|---|---|---|---|
| POST | `/payments/authorize` | JSON body, `Idempotency-Key?` header | Authorize a payment |
| POST | `/payments/{id}/capture` | `Idempotency-Key?` header | Capture an authorized payment |
| POST | `/payments/{id}/void` | `Idempotency-Key?` header | Void an authorized payment |
| POST | `/payments/{id}/refund` | `Idempotency-Key?` header | Refund a captured payment |
| GET | `/payments/{id}` | | Get a payment |
| GET | `/orders/{order_id}/payments` | | Get payment by order |
| GET | `/customers/{customer_id}/payments` | | List payments by customer |
| GET | `/docs` | | Swagger UI documentation |
| GET | `/openapi.json` | | OpenAPI 3.0.3 specification |

## Idempotency

Pass an optional `Idempotency-Key` header on any mutating operation (authorize, capture, void, refund). The same key with the same payload replays the cached response; a different payload returns `IdempotencyConflict` once the first request has completed (while it is still in flight, callers poll briefly and may time out or take over a released key). The request hash includes the operation, so a key cannot be reused across operations.

The gateway decouples client keys from bank calls: an internal UUID is always generated for the bank and recorded in the `inflight` table, ensuring bank calls remain idempotent and recoverable even when the client omits its key.

## State Machine

`PENDING → AUTHORIZED → CAPTURED → REFUNDED` and `AUTHORIZED → VOIDED`. All other transitions are rejected.

## Recovery

A background worker scans every 30 seconds for stuck payments (in-flight markers older than 5 minutes). Using the recorded operation (`capture`, `void`, `refund`) and bank idempotency key, it safely replays bank operations with bank-side deduplication (a stuck `PENDING` authorize cannot be replayed — no card details are stored — so it is logged for manual reconciliation). Post-bank writes are committed in a single atomic transaction. The worker also reconciles stranded `processing` idempotency keys older than 5 minutes (completing them if their operation reached its target state, otherwise deleting them for safe retry) and sweeps stale authorizations (>7 days), voiding them at the bank.

## Test

```bash
cargo test --bin Uno
```

Integration tests require a Postgres database via `DATABASE_URL`; the authorize/capture/refund flow tests additionally require the mock bank running at `localhost:8787`.

## Tradeoffs

See `TRADEOFFS.md` for design decisions around idempotency, recovery consistency, and polling intervals, including a note on reconciliation gaps.

---

## Related Documents

- [Architecture & Design Decisions](ARCHITECTURE.md) — system design, data flow, module boundaries, database schema, HTTP API
- [Features](FEATURES.md) — all implemented features, what's not implemented, testing, configuration
