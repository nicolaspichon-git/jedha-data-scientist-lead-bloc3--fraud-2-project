-- What the business database is doing right now: working, or waiting?
-- Block: B32.
-- Lot: B32-L2.
-- Competency: B32-C4.
--
-- WRITTEN FOR "the DAG seems stuck on backfill_features" (managed database,
-- 2026-12-08). backfill_features is ONE statement run on the server -- an
-- UPDATE of every row of fd_transactions from a window function -- so the
-- network plays no part in it while it runs; what matters is whether the
-- server is computing, writing, or blocked behind someone else's lock.
--
-- Read the wait_event_type column:
--   (empty), state active  computing (sorting, the window function)
--   IO                     reading or writing the disk -- the usual limit
--                          of a small managed instance
--   Lock                   WAITING for a lock: blocked_by names the session
--   Client                 waiting for the client (idle in transaction)
-- Replay it a minute later: the table size and the temporary bytes should
-- move if the work does.
\pset footer off
SELECT pid,
       usename,
       application_name                                 AS app,
       state,
       wait_event_type,
       wait_event,
       date_trunc('second', now() - xact_start)         AS in_xact,
       date_trunc('second', now() - query_start)        AS in_query,
       pg_blocking_pids(pid)                            AS blocked_by,
       left(regexp_replace(query, '\s+', ' ', 'g'), 70) AS query
FROM   pg_stat_activity
WHERE  datname = current_database()
  AND  pid <> pg_backend_pid()
ORDER  BY xact_start NULLS LAST;

SELECT pg_size_pretty(pg_total_relation_size('fd_transactions')) AS fd_transactions_size,
       pg_size_pretty(temp_bytes)                                AS temp_written_since_reset,
       temp_files
FROM   pg_stat_database
WHERE  datname = current_database();
