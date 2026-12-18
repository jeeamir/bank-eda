-- Demo: partition pruning and indexes with EXPLAIN ANALYZE.
-- Everything runs inside one transaction and is rolled back at the end,
-- so the demo data does not stay in the database.
--
-- Run:
--   docker exec -i transaction_db psql -U $TRANSACTION_DB_USER -d $TRANSACTION_DB_NAME < transaction-service/sql/explain_demo.sql

BEGIN;

-- 100 000 synthetic transfers from 1 000 accounts, spread over Nov 2026 - Mar 2027
INSERT INTO transactions (id, from_account, to_account, amount, status, created_at, updated_at)
SELECT gen_random_uuid(),
       'ACC-' || (10000 + g % 1000),
       'ACC-' || (20000 + g % 1000),
       (g % 500000) + 1,
       (ARRAY['COMPLETED','COMPLETED','COMPLETED','FAILED','REJECTED_FRAUD'])[1 + g % 5],
       ts, ts
FROM generate_series(1, 100000) AS g,
     LATERAL (SELECT timestamptz '2026-11-01' + (g % 150) * interval '1 day' + (g % 86400) * interval '1 second' AS ts) t;

-- 3 history rows per transfer = 300 000 rows, each routed to its monthly partition
INSERT INTO transaction_status_history (transaction_id, status, reason, changed_at)
SELECT t.id, s.status, 'demo', t.created_at + s.n * interval '1 second'
FROM transactions t
CROSS JOIN (VALUES (0, 'PENDING'), (1, 'FRAUD_CHECK_PASSED'), (2, 'COMPLETED')) AS s(n, status)
WHERE t.to_account LIKE 'ACC-2%';

ANALYZE transactions;
ANALYZE transaction_status_history;

\echo '=== rows per partition ==='
SELECT tableoid::regclass AS partition, count(*) FROM transaction_status_history GROUP BY 1 ORDER BY 1;

\echo '=== 1. Partition pruning: only the January partition is scanned ==='
EXPLAIN ANALYZE
SELECT status, count(*)
FROM transaction_status_history
WHERE changed_at >= '2027-01-01' AND changed_at < '2027-02-01'
GROUP BY status;

\echo '=== 2. Without a filter on the partition key: every partition is scanned ==='
EXPLAIN ANALYZE
SELECT status, count(*)
FROM transaction_status_history
GROUP BY status;

\echo '=== 3. Index idx_tx_from_created: latest 10 transfers of one account (no sort, no full scan) ==='
EXPLAIN ANALYZE
SELECT id, amount, created_at
FROM transactions
WHERE from_account = 'ACC-10042'
ORDER BY created_at DESC
LIMIT 10;

\echo '=== 4. Same query with indexes disabled: sequential scan + sort ==='
SET LOCAL enable_indexscan = off;
SET LOCAL enable_bitmapscan = off;
EXPLAIN ANALYZE
SELECT id, amount, created_at
FROM transactions
WHERE from_account = 'ACC-10042'
ORDER BY created_at DESC
LIMIT 10;

ROLLBACK;
