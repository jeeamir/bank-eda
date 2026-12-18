# Bank Transfers with Fraud Detection — Event-Driven Microservices on Kafka

A money-transfer system where every transfer passes an automatic fraud check before the money moves.
Four independent microservices, each with **its own database of a different type**, communicate **only through events** in an Apache Kafka cluster (choreography saga — no service calls another service directly).

```
client ──POST /transactions──▶ Transaction Service ──TransactionCreated──▶ [transactions]
                                     ▲                                          │
                                     │                                          ▼
                                     │                          Fraud Service ×3 (consumer group)
                                     │                                          │
                                     │                 TransactionApproved / FraudDetected
                                     │                                          ▼
                                     ├──────────────────────────────────── [fraud-results]
                                     │                                          │
                                     │                                          ▼
                                     │                                   Account Service
                                     │                                          │
                                     │                     TransferCompleted / TransferFailed
                                     │                                          ▼
                                     └──────────────────────────────────── [account-events]
                                                                                │
                                                     Notification Service ◀─────┘ (+ fraud-results)
```

## 1. Services

| Service | Port | Database | Role | Produces | Consumes |
|---|---|---|---|---|---|
| **Transaction Service** | 8001 | PostgreSQL 17 **primary + streaming read replica** | API entry point, owns the transfer and its status history | `TransactionCreated` | `fraud-results`, `account-events` |
| **Fraud Service** (×3 replicas) | — | PostgreSQL 17 | Rule-based risk scoring, blacklist, sender history | `TransactionApproved`, `FraudDetected` | `transactions` |
| **Account Service** | 8003 | MySQL 8 | Balances and double-entry ledger; debits/credits money | `TransferCompleted`, `TransferFailed` | `fraud-results` |
| **Notification Service** | 8004 | MongoDB 8 | Stores a notification for each participant | — | `fraud-results`, `account-events` |

Infrastructure: **3 Kafka brokers** (KRaft, no ZooKeeper), `kafka-init` (creates topics), Kafka UI on **:8080**.

**Transfer status machine** (Transaction Service):
`PENDING → FRAUD_CHECK_PASSED → COMPLETED`, or `PENDING → REJECTED_FRAUD`, or `FRAUD_CHECK_PASSED → FAILED` (e.g. insufficient funds).

## 2. How exam topics are implemented

| Topic | What is implemented | Where to look |
|---|---|---|
| **Foundations** (reliability, scalability, maintainability) | Kafka cluster survives a broker failure; Fraud Service scales horizontally to 3 instances; layered code (api → service → repository → messaging); health checks and `depends_on` ordering | `docker-compose.yml`, `*/app/` |
| **Data models & query languages** | Polyglot persistence: relational (PostgreSQL, MySQL, SQL), document (MongoDB, JSON documents + query API). Each service owns its schema (database-per-service) | `*/migrations/`, `notification-service/app/repositories/` |
| **Storage & retrieval** | B-tree indexes on lookup columns; unique index `(event_id, account_id)` in MongoDB; append-only ledger and status history; Kafka itself is an append-only log | migrations, `notification_repository.py` |
| **Encoding & data formats** | Versioned event envelope (`event_id`, `event_type`, `event_version`, `occurred_at`, `data`) serialized as JSON; money is sent as a string to avoid float precision loss | `*/app/messaging/events.py` |
| **Replication** | (1) Kafka: every partition has **3 replicas**, `min.insync.replicas=2`, producers use `acks=all` → a write survives the loss of one broker. (2) PostgreSQL **streaming replication**: `transaction_db_replica` is cloned with `pg_basebackup -R` and follows the primary's WAL; it is read-only. Writes go to the primary, `GET /transactions/{id}` reads from the replica with automatic fallback to the primary | `docker-compose.yml`, `transaction-service/app/db.py` (`get_read_conn`) |
| **Partitioning** | All topics have 3 partitions; key = `from_account`, so all events of one account land in one partition and are processed **in order**. 3 Fraud Service instances in one consumer group each get their own partition; on failure Kafka rebalances (logged as `Partitions assigned/revoked`) | `kafka-init` in compose, `producer.py`, `consumer.py` |
| **Transactions** | Local ACID transactions in every service; Account Service locks both rows with `SELECT … FOR UPDATE` and writes balances + ledger + processed marker in **one** transaction; cross-service consistency via **choreography saga** with compensating outcome events (`FraudDetected`, `TransferFailed`) | `account-service/app/services/account_service.py`, `transaction-service/app/db.py` |
| **Distributed systems problems** | At-least-once delivery (manual offset commit after processing) + **idempotent consumers** (`processed_transactions` table in MySQL, unique index in MongoDB) → duplicates are safe; idempotent producer (`enable.idempotence=true`) | `consumer.py`, `producer.py`, `account_repository.py` |
| **Consistency & consensus** | Eventual consistency between services and between primary/replica (replication lag); Kafka KRaft controllers form a **Raft quorum of 3** (`1@kafka-1,2@kafka-2,3@kafka-3`) for leader election and metadata | `docker-compose.yml` (`KAFKA_CONTROLLER_QUORUM_VOTERS`) |
| **Event-driven architecture** | 3 topics, 5 business events, 2 producers+ / 4 consumers, choreography saga, consumer groups, event versioning | `*/app/messaging/` |

## 3. Fraud rules (Fraud Service)

| Rule | Condition | Score |
|---|---|---|
| BLACKLISTED | sender or receiver is blacklisted (`ACC-6666`, `ACC-9999`) | 100 |
| LARGE_AMOUNT | amount ≥ 1 000 000 | 40 |
| VELOCITY | ≥ 3 transfers from the sender in 60 s | 40 |
| UNUSUAL_AMOUNT | > 5× the sender's average (history ≥ 3) | 30 |
| NEW_RECEIVER | first transfer to this receiver and amount ≥ 200 000 | 15 |
| NIGHT_TIME | 00:00–05:00 Asia/Almaty | 15 |

Score is capped at 100; a transfer is **blocked when score ≥ 70**.

## 4. Run

Requirements: Docker Desktop (≈ 6 GB RAM for containers).

```bash
cp .env.example .env        # fill in passwords
docker compose up -d --build
docker compose ps -a        # kafka-init and fraud-migrate must be "Exited (0)", the rest "Up/healthy"
```

Seed accounts (MySQL): `ACC-1001` 500 000 · `ACC-1002` 250 000 · `ACC-1003` 50 000 · `ACC-1004` 3 000 000 · `ACC-6666` 0 (blacklisted).

Clean restart: `docker compose down -v && docker compose up -d --build`.

## 5. Demo scenarios

```bash
# 1. Successful transfer → COMPLETED
curl -s -X POST localhost:8001/transactions -H 'Content-Type: application/json' \
  -d '{"from_account":"ACC-1001","to_account":"ACC-1002","amount":15000}'
curl -s localhost:8001/transactions/<id>          # read from the replica; history shows all statuses
curl -s localhost:8003/accounts/ACC-1001          # balance decreased, ledger entry added
curl -s "localhost:8004/notifications?account_id=ACC-1001"

# 2. Fraud → REJECTED_FRAUD (blacklisted receiver)
curl -s -X POST localhost:8001/transactions -H 'Content-Type: application/json' \
  -d '{"from_account":"ACC-1001","to_account":"ACC-9999","amount":100}'

# 3. Insufficient funds → FAILED
curl -s -X POST localhost:8001/transactions -H 'Content-Type: application/json' \
  -d '{"from_account":"ACC-1003","to_account":"ACC-1002","amount":999999}'

# 4. Velocity rule: 4 fast transfers from one account → the 4th is blocked
for i in 1 2 3 4; do curl -s -X POST localhost:8001/transactions -H 'Content-Type: application/json' \
  -d '{"from_account":"ACC-1004","to_account":"ACC-1001","amount":1000}'; echo; done
```

### Failure scenarios

```bash
# Broker failure: the system keeps working (RF=3, min ISR=2)
docker stop kafka-2
# → send a transfer: it still reaches COMPLETED; Kafka UI shows new partition leaders
docker start kafka-2

# Consumer failure: Kafka rebalances partitions to the surviving Fraud instances
docker compose ps fraud-service
docker stop <one fraud-service container>
docker compose logs fraud-service | grep -i "assigned"

# Replication: the replica is read-only and follows the primary
docker exec transaction_db_replica psql -U <user> -d <db> -c "select pg_is_in_recovery();"   # t
docker exec transaction_db psql -U <user> -d <db> -c "select client_addr, state from pg_stat_replication;"  # streaming
docker stop transaction_db_replica   # GET /transactions/{id} still works (fallback to primary)
```

## 6. Design decisions & trade-offs

- **Choreography instead of orchestration** — no central coordinator and no single point of failure; the cost is that the flow is spread across services (documented in the diagram above).
- **At-least-once + idempotency instead of exactly-once** — simpler and works across different databases; every consumer tolerates duplicates.
- **Asynchronous replication** — fast writes; the replica may lag by milliseconds, so a read right after `POST` can show an older status (eventual consistency). Reads that must be fresh could go to the primary.
- **Key = `from_account`** — keeps per-account ordering (important for velocity checks and balances); a very active account becomes a hot partition.

## 7. Limitations / future work

- Event publishing happens after the DB commit; a crash between them can lose an event → **Transactional Outbox** pattern.
- Failed events are logged and skipped → retries with backoff and a **dead-letter topic** (`*.dlq` topics are already created).
- JSON without a schema registry → **Avro + Schema Registry** for enforced schema evolution.
- No authentication on the HTTP API.
