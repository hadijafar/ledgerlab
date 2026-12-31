# Architecture

LedgerLab is a Kotlin/Spring modular monolith. PostgreSQL is the source of durable transfer, journal, idempotency, projection, reconciliation, and outbox state. Flyway applies schema changes. The React/Vite UI calls the backend over REST; Vite proxies `/api` to local Spring Boot during development.

## Transfer transaction boundary

The transfer service validates request fields and the demo identity, claims the caller-scoped idempotency key, then locks both accounts in stable UUID order. It checks account state and funds before writing the transfer, journal transaction, balanced journal entries, projections, outbox event, and original idempotent result in one database transaction. A database uniqueness constraint makes the idempotency key unique within its scope. A same-key payload mismatch conflicts; a repeated matching request returns the existing result.

The application does not make network calls while holding account locks. A scheduled outbox dispatcher publishes after the ledger transaction commits. The default adapter logs locally; the `kafka` profile hands events to Kafka keyed by aggregate ID. A successful Kafka send followed by a failed database acknowledgement can cause a duplicate send, so delivery is at-least-once, not exactly-once.

## Reversal and reconciliation

A reversal takes a new set of account locks, verifies the transfer is still posted, checks that compensation cannot make the destination balance negative, then appends compensating entries, marks the original transfer reversed, updates projections, and writes a reversal outbox event atomically. The database's unique reversal link prevents duplicate reversal linkage.

Opening balances and transactions are journaled. Reconciliation derives each customer balance from journal effects and compares it with the stored projection. It persists the result; it does not alter journal data or silently repair the projection.

## Current boundaries

Kafka consumers persist a `(consumer_name, event_id)` receipt before acknowledging; replayed messages are deduplicated. Listener exceptions retry three times with a one-second fixed backoff and then route to `<topic>.DLT`; a DLT consumer records the original payload and error for inspection through the API/UI. Replay remains manual. PostgreSQL and Kafka Testcontainers integration tests run in CI and therefore require Docker. Authentication is a fixed local demo identity. There is no real payment connection or production-grade security.
