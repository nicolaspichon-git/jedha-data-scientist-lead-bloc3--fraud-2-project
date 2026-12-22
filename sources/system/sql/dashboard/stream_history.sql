-- The stream hour by hour: payments, and how long after them the chain knew.
-- The series behind the history charts of the operations page (B32-L3).
-- Block: B32.
-- Lot: B32-L3.
-- Competency: B32-C4.
-- Covers: B32-EC3-05.
--
-- WHOLE HOURS ONLY, on the payment's instant (txn_ts): the current hour is left
-- out, or its volume would always look like a fall. generate_series gives one
-- row per hour even when nothing was paid, so an empty hour is a gap in the
-- line and not a straight stroke across it.
--
-- NO SCORE STAGE, on purpose. The first score of each payment is one lookup in
-- fd_scores per transaction, scattered over the table: over weeks that is
-- slow on a cold cache, and the dashboard's queries are cut at 20 seconds. The
-- storage and the notification bracket it.
--
-- MEDIAN AND P95 FOR THE STORAGE, THE MEDIAN ALONE FOR THE NOTIFICATION: an
-- hour holds about 160 payments but only a handful of alerts, too few for a
-- 95th percentile. The p95 of the notification is in stream_latency.sql, over
-- a day.
--
-- Parameters: start.
WITH bounds AS (
    SELECT date_trunc('hour', %(start)s::timestamptz) AS start_,
           date_trunc('hour', now())                  AS end_
),
paid AS (
    SELECT t.txn_id, t.txn_ts, t.ingested_at,
           date_trunc('hour', t.txn_ts) AS hour
      FROM fd_transactions t
      JOIN fd_stream_batches b ON b.batch_id = t.batch_id
     WHERE t.txn_ts >= (SELECT start_ FROM bounds)
       AND t.txn_ts <  (SELECT end_ FROM bounds)
),
stored AS (
    SELECT hour,
           count(*) AS payments,
           percentile_cont(0.5)  WITHIN GROUP (
               ORDER BY extract(epoch FROM ingested_at - txn_ts)) AS stored_median_s,
           percentile_cont(0.95) WITHIN GROUP (
               ORDER BY extract(epoch FROM ingested_at - txn_ts)) AS stored_p95_s
      FROM paid
     GROUP BY hour
),
notified AS (
    SELECT p.hour,
           percentile_cont(0.5) WITHIN GROUP (
               ORDER BY extract(epoch FROM f.notified_at - p.txn_ts)) AS notified_median_s
      FROM paid p
      JOIN fd_frauds f ON f.txn_id = p.txn_id
     WHERE f.notified_at IS NOT NULL
     GROUP BY p.hour
)
SELECT h.hour,
       coalesce(s.payments, 0) AS payments,
       s.stored_median_s,
       s.stored_p95_s,
       n.notified_median_s
  FROM bounds
 CROSS JOIN LATERAL generate_series(bounds.start_,
                                    bounds.end_ - interval '1 hour',
                                    interval '1 hour') AS h(hour)
  LEFT JOIN stored   s ON s.hour = h.hour
  LEFT JOIN notified n ON n.hour = h.hour
 ORDER BY h.hour;
