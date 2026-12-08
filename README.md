# Real-Time Stock Price Alert System

## Architecture

```mermaid
flowchart LR
  U[User] --> API[Laravel API]
  API -->|alert + outbox row, one transaction| PG[(Postgres)]
  PG --> W[Outbox worker]
  W --> R[(Redis alerts)]
  S[Price simulator] --> P[prices stream]
  P --> E[Matching engine]
  R --> E
  E --> T[triggers stream]
  T --> N[Notifier]
  N --> PG
```

## T1: Redis outage

| | Before (naive) | After (outbox) |
|---|---|---|
| API response while Redis is down | 500 | 201 |
| Result | client retry created a duplicate alert | alert reached Redis once after restart |

## Client retries

Same `Idempotency-Key` twice: first 201, then 200 with the same alert id.

## T2 and T3

Results to be added.
