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

## Architecture diagram

```mermaid
flowchart LR
    client([Client])

    subgraph TS[Transaction Service :8001]
        tapi[REST API]
        relay[Outbox relay]
    end
    tdb[(PostgreSQL primary<br/>transactions<br/>status_history partitioned<br/>outbox)]
    trep[(PostgreSQL read replica<br/>streaming WAL)]

    subgraph K[Kafka cluster - KRaft, 3 brokers, RF=3, min ISR=2]
        t1{{transactions<br/>3 partitions}}
        t2{{fraud-results<br/>3 partitions}}
        t3{{account-events<br/>3 partitions}}
        dlq{{*.dlq topics}}
    end

    subgraph FS[Fraud Service x3 - one consumer group]
        f1[fraud-1]
        f2[fraud-2]
        f3[fraud-3]
    end
    fdb[(PostgreSQL<br/>fraud_checks<br/>blacklist)]

    AS[Account Service :8003]
    adb[(MySQL<br/>accounts<br/>ledger)]

    NS[Notification Service :8004]
    ndb[(MongoDB<br/>notifications)]

    client -- POST / GET --> tapi
    tapi -- "write: transfer + event in 1 ACID tx" --> tdb
    tapi -- "read" --> trep
    tdb -. WAL streaming .-> trep
    relay -- "poll unpublished" --> tdb
    relay -- TransactionCreated --> t1

    t1 --> f1 & f2 & f3
    FS --> fdb
    FS -- "TransactionApproved / FraudDetected" --> t2

    t2 --> AS
    AS --> adb
    AS -- "TransferCompleted / TransferFailed" --> t3

    t2 --> tapi
    t3 --> tapi
    t2 --> NS
    t3 --> NS
    NS --> ndb

    FS -. "failed after retries" .-> dlq
    AS -.-> dlq
    NS -.-> dlq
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
| **Foundations** (reliability, scalability, maintainability) | Kafka cluster survives a broker failure; Fraud Service scales horizontally to 3 instances; throughput and end-to-end latency measured with **Locust**; layered code (api → service → repository → messaging); health checks and `depends_on` ordering | `docker-compose.yml`, `*/app/` |
| **Data models & query languages** | Polyglot persistence: relational (PostgreSQL, MySQL, SQL), document (MongoDB, JSON documents + query API). Each service owns its schema (database-per-service) | `*/migrations/`, `notification-service/app/repositories/` |
| **Storage & retrieval** | B-tree indexes chosen for real queries: composite `(from_account, created_at DESC)` serves "latest transfers of an account" without a sort; partial index `outbox(created_at) WHERE published_at IS NULL`; unique index `(event_id, account_id)` in MongoDB. Proven with `EXPLAIN ANALYZE` on 100k/300k rows (index scan 0.04 ms vs seq scan + sort 5.5 ms). Append-only ledger, history and Kafka log | `transaction-service/migrations/versions/0002_*.py`, `transaction-service/sql/explain_demo.sql` |
| **Encoding & data formats** | Versioned event envelope (`event_id`, `event_type`, `event_version`, `occurred_at`, `data`) serialized as JSON; money is sent as a string to avoid float precision loss | `*/app/messaging/events.py` |
| **Replication** | (1) Kafka: every partition has **3 replicas**, `min.insync.replicas=2`, producers use `acks=all` → a write survives the loss of one broker. (2) PostgreSQL **streaming replication**: `transaction_db_replica` is cloned with `pg_basebackup -R` and follows the primary's WAL; it is read-only. Writes go to the primary, `GET /transactions/{id}` reads from the replica with automatic fallback to the primary | `docker-compose.yml`, `transaction-service/app/db.py` (`get_read_conn`) |
| **Partitioning** | **PostgreSQL declarative partitioning**: `transaction_status_history` is `PARTITION BY RANGE (changed_at)` with monthly partitions + DEFAULT; queries with a time filter touch only one partition (*partition pruning*, shown by `EXPLAIN ANALYZE`). **Kafka**: all topics have 3 partitions; key = `from_account`, so all events of one account land in one partition and are processed **in order**. 3 Fraud Service instances in one consumer group each get their own partition; on failure Kafka rebalances (logged as `Partitions assigned/revoked`) | `kafka-init` in compose, `producer.py`, `consumer.py` |
| **Transactions** | **Transactional Outbox**: Transaction Service writes the transfer, its history row and the `TransactionCreated` event into the `outbox` table in **one ACID transaction**; a background relay publishes unpublished rows to Kafka (`FOR UPDATE SKIP LOCKED`) and marks them `published_at` → no lost events if Kafka is down or the service crashes after commit. Local ACID transactions in every service; Account Service locks both rows with `SELECT … FOR UPDATE` and writes balances + ledger + processed marker in **one** transaction; cross-service consistency via **choreography saga** with compensating outcome events (`FraudDetected`, `TransferFailed`) | `account-service/app/services/account_service.py`, `transaction-service/app/services/transaction_service.py` (`create_transfer`), `messaging/outbox_relay.py`, `migrations/versions/0003_outbox.py` |
| **Distributed systems problems** | **Retries with exponential backoff** (0.5 s → 1 s → 2 s) and a **dead-letter queue**: a message that still fails, or cannot be parsed, is moved to `<topic>.dlq` with the error, attempt count and original partition/offset in headers, so one poison message does not block the partition. At-least-once delivery (manual offset commit after processing) + **idempotent consumers** (`processed_transactions` table in MySQL, unique index in MongoDB) → duplicates are safe; idempotent producer (`enable.idempotence=true`) | `*/app/messaging/consumer.py`, `producer.py`, `account_repository.py` |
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

### Transactional Outbox

```bash
source .env
docker stop kafka-1 kafka-2 kafka-3          # Kafka is completely down
curl -s -X POST localhost:8001/transactions -H 'Content-Type: application/json' \
  -d '{"from_account":"ACC-1001","to_account":"ACC-1002","amount":500}'   # still 202 Accepted
docker exec transaction_db psql -U $TRANSACTION_DB_USER -d $TRANSACTION_DB_NAME \
  -c "select event_id, topic, published_at from outbox order by created_at desc limit 3;"   # published_at is NULL
docker start kafka-1 kafka-2 kafka-3
# a few seconds later published_at is filled and the transfer reaches COMPLETED
```

### Retry + dead-letter queue

```bash
# a message that is not JSON -> straight to transactions.dlq
echo 'this is not json' | docker exec -i kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 --topic transactions
# a valid JSON event with missing fields -> handler fails 4 times (backoff 0.5/1/2 s) -> DLQ
echo '{"event_type":"TransactionCreated","data":{}}' | docker exec -i kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 --topic transactions
docker compose logs fraud-service | grep -E "Retrying|moved to"
# Kafka UI -> topic transactions.dlq -> messages + headers (error, attempts, original_offset)
```

### Partitioning and indexes (EXPLAIN ANALYZE)

```bash
source .env
docker exec transaction_db psql -U $TRANSACTION_DB_USER -d $TRANSACTION_DB_NAME -c "\d+ transaction_status_history"
docker exec -i transaction_db psql -U $TRANSACTION_DB_USER -d $TRANSACTION_DB_NAME < transaction-service/sql/explain_demo.sql
```
The script generates 100 000 transfers and 300 000 history rows inside a transaction, prints the plans and rolls everything back. Expected: query 1 scans only `transaction_status_history_2027_01`; query 3 uses `Index Scan using idx_tx_from_created` (~0.04 ms) while query 4 without indexes does `Seq Scan` + `Sort` (~5 ms).

### Load test (Locust)

```bash
python3 -m venv .venv-load && source .venv-load/bin/activate && pip install locust
locust -f loadtest/locustfile.py --host http://localhost:8001 --headless -u 20 -r 5 -t 60s --csv loadtest/results_3_replicas
docker compose up -d --scale fraud-service=1
locust -f loadtest/locustfile.py --host http://localhost:8001 --headless -u 20 -r 5 -t 60s --csv loadtest/results_1_replica
docker compose up -d --scale fraud-service=3
```
`POST /transactions` = API latency; `E2E transfer -> final status` = time through the whole Kafka pipeline.

## 6. Design decisions & trade-offs

- **Choreography instead of orchestration** — no central coordinator and no single point of failure; the cost is that the flow is spread across services (documented in the diagram above).
- **At-least-once + idempotency instead of exactly-once** — simpler and works across different databases; every consumer tolerates duplicates.
- **Outbox instead of publishing after commit** — no lost events; the cost is an extra table and a small delay (relay polls every 0.5 s).
- **Asynchronous replication** — fast writes; the replica may lag by milliseconds, so a read right after `POST` can show an older status (eventual consistency). Reads that must be fresh could go to the primary.
- **Key = `from_account`** — keeps per-account ordering (important for velocity checks and balances); a very active account becomes a hot partition.

## 7. Encoding choice: JSON with a versioned envelope

Every event uses the same envelope (`*/app/messaging/events.py`):

```json
{
  "event_id": "uuid",              // unique id -> idempotent consumers
  "event_type": "TransactionCreated",
  "event_version": 1,              // schema version of `data`
  "occurred_at": "2026-12-18T12:03:31Z",
  "producer": "transaction-service",
  "data": { "transaction_id": "...", "amount": "15000.00", ... }
}
```

- **Why JSON:** human-readable in Kafka UI and logs, supported by every language and database used here (Python, PostgreSQL `JSONB`, MongoDB documents), no extra infrastructure.
- **Money as a string** (`"15000.00"`), parsed into `Decimal` — binary floats cannot represent decimal amounts exactly.
- **Schema evolution rules:** new fields are added as optional, so old consumers ignore them (forward compatibility) and new consumers use defaults when a field is missing (backward compatibility). A breaking change increments `event_version`, and consumers branch on it.
- **Trade-off vs Avro/Protobuf:** binary formats are smaller and a Schema Registry enforces compatibility at write time; JSON is larger and the contract is enforced by code. For this message volume readability was chosen.

## 8. Database schemas

| Service | Database | Schema definition | Tables / collections |
|---|---|---|---|
| Transaction | PostgreSQL | `transaction-service/migrations/versions/` (Alembic: `8b3f199ba846`, `0002_partitioning`, `0003_outbox`) | `transactions`, `transaction_status_history` (partitioned by month), `outbox` |
| Fraud | PostgreSQL | `fraud-service/migrations/versions/31fa19b5daf6_create_fraud_tables.py` | `fraud_checks`, `transaction_history`, `blacklisted_accounts` |
| Account | MySQL | `account-service/migrations/versions/0001_create_account_tables.py` | `accounts`, `ledger_entries`, `processed_transactions` |
| Notification | MongoDB | `notification-service/app/db.py` (indexes created at startup) | `notifications`, unique index `(event_id, account_id)`, index `(account_id, created_at desc)` |

Migrations run automatically on start (`alembic upgrade head`; for the 3 Fraud replicas a separate one-shot `fraud-migrate` container runs them once).

## 9. Operational notes

- The Outbox lives in Transaction Service, the entry point of the saga, where a lost event would leave a transfer in `PENDING` forever. Fraud and Account Service rely on idempotent handlers and at-least-once delivery.
- Messages in `*.dlq` keep the original key, value and the reason in headers, so they can be inspected in Kafka UI and re-published to the original topic after the cause is fixed.
- Monthly partitions are created by migration up to March 2027; rows outside this range go to the `DEFAULT` partition. In production a scheduled job (e.g. `pg_partman`) creates partitions ahead of time.
- The HTTP API has no authentication; it is meant to run inside a private network behind an API gateway.
