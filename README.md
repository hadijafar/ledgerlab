# LedgerLab

**A correctness-first educational ledger demonstrating double-entry transfers, idempotency, reversals, and reconciliation.**

LedgerLab is a portfolio project for exploring the engineering principles behind financial ledgers. It uses synthetic demo data only: it does not connect to banks, process payments, or move real money. It is an educational simulation, not a production financial system.

## What it demonstrates

- Double-entry journal lines for posted transfers: each transfer has equal debit and credit amounts.
- Atomic transfer handling using a database transaction.
- Durable idempotency keys scoped to the local demo identity; replays of the same request return the original result, while a changed request conflicts.
- Concurrent account coordination using database row locks to protect against overspending.
- Compensating reversals that append new journal entries rather than editing the original posted entries.
- A PostgreSQL-backed transactional outbox record written alongside transfer and reversal changes.
- A reconciliation endpoint that compares the account projection with a replay of journal effects.

## Architecture

```mermaid
flowchart LR
  UI[React + TypeScript + Vite] -->|REST| API[Kotlin + Spring Boot]
  API -->|transactional JDBC| DB[(PostgreSQL)]
  API -->|atomic ledger writes| L[Transfers + journal + balances]
  API -->|same DB transaction| O[Outbox records]
```

The initial design is a modular monolith. The backend uses Kotlin, Spring Boot, Gradle, JDBC, and Flyway. PostgreSQL stores the ledger and projections; the frontend is React and TypeScript.

#See [the accounting model](docs/accounting-model.md) and [architecture notes](docs/architecture.md) for more detail.

## Accounting convention

Accounts use a simple customer-balance (liability-style) convention: a debit decreases the source customer balance and a credit increases the destination customer balance. Transfers are CAD-only, and cross-currency operations are rejected. Account balance values are stored as integer minor units (cents).

Seeded balances are represented by balanced opening journal entries against a control account, so reconciliation derives balances from journal history rather than hard-coded opening amounts.

## Run locally

Prerequisites: JDK 23, Docker Desktop with its engine running, Node.js 20+, and npm. The Gradle wrapper is included.

1. Start the database:
   ```bash
   docker compose -f infra/docker-compose.yml up -d
   ```
2. Start the API from the repository root:
   ```bash
   SPRING_PROFILES_ACTIVE=kafka ./gradlew bootRun
   ```
   Flyway creates the schema and seeds two synthetic CAD demo accounts. The API listens on `http://localhost:8080`. Kafka is configured at `localhost:9092`; the `kafka` profile uses topic `ledgerlab.events` and group `ledgerlab-ledger-audit`. For a local run without Kafka, use `./gradlew bootRun`; the local logging adapter will hand off outbox events instead.
3. In another terminal, start the frontend:
   ```bash
   cd frontend
   npm install
   npm run dev
   ```
4. Open `http://localhost:5173`.

Local database settings can be overridden with `DATABASE_URL`, `DATABASE_USER`, `DATABASE_PASSWORD`, and `PORT`. Compose credentials are development defaults only; do not reuse them outside local development.

## Try a transfer

The UI lets you transfer between the two seeded demo accounts and request a reversal. The transfer API requires an `Idempotency-Key` header. Example:

```bash
curl -X POST http://localhost:8080/api/transfers \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-transfer-001' \
  -d '{"sourceAccountId":"10000000-0000-0000-0000-000000000001","destinationAccountId":"10000000-0000-0000-0000-000000000002","amountMinor":5000,"currency":"CAD"}'
```

The amount is in minor units: `5000` means CAD $50.00. Repeating the same key and request returns the existing transfer; using that key with different request data returns `IDEMPOTENCY_KEY_CONFLICT`.

## API overview

| Method | Endpoint | Purpose |
|---|---|---|
| `GET` | `/api/accounts` | List demo accounts and projected balances |
| `GET` | `/api/accounts/{id}/transactions` | List transfers associated with an account |
| `POST` | `/api/transfers` | Post an idempotent CAD transfer |
| `GET` | `/api/transfers/{id}` | Read a transfer result |
| `POST` | `/api/transfers/{id}/reverse` | Append a compensating transfer, if eligible |
| `GET` | `/api/journal-transactions/{journalTransactionId}` | Read journal lines by journal transaction ID |
| `POST` | `/api/accounts/{id}/reconciliation` | Run reconciliation for an account |
| `GET` | `/api/outbox` | Inspect pending/published outbox rows and errors |
| `GET` | `/api/events/processed` | Inspect events recorded by the deduplicating audit consumer |
| `GET` | `/api/events/dead-letter` | Inspect Kafka records routed to the dead-letter topic |

A reversal is rejected if it would make the receiving account balance negative. Original journal entries are retained. Transfer results include their journal transaction ID, and the UI can expand an activity item to inspect its debit and credit lines.

## Tests and current status

Run backend checks with `./gradlew test` and build the frontend with `cd frontend && npm run build`.

PostgreSQL and Kafka Testcontainers integration tests verify balanced entries, sequential and simultaneous same-key retries, payload conflicts, insufficient-funds rollback, concurrent overspending prevention, reversal history preservation, outbox retry/restart behavior, consumer deduplication, Kafka delivery, dead-letter routing, and reconciliation discrepancy detection.

## Known gaps and next steps

- Kafka delivery is at-least-once: a broker send can succeed before the database marks an outbox row published, so duplicate messages are possible. The consumer deduplicates by stable event ID in PostgreSQL.
- Kafka listener processing retries three times with a one-second fixed backoff, then publishes to the corresponding `.DLT` topic. Dead letters are recorded for inspection; replay tooling is not included.
- Outbox, consumer, and dead-letter status are available in the UI and API.
- Replace the local demo identity with real authentication only if the project scope later calls for it; the current identity is not production authentication.

No claims of production readiness, regulatory compliance, security certification, or high-scale performance are made.
