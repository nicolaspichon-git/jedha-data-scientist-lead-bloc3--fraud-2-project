-- Throughput and end-to-end latency of the stream over a sliding window: from
-- the payment to its storage, its score, its alert and the alert's
-- notification. Read by the dashboard (B32-L3).
-- Block: B32.
-- Lot: B32-L3.
-- Competency: B32-C4.
-- Covers: B32-EC3-05, B32-EC4-03.
--
-- THE PAYMENT'S INSTANT IS txn_ts, the producer's current_time: the moment the
-- payment happened, as the source dates it. Each stage is read where the
-- pipeline dates it, by the server's clock: ingested_at (fd_transactions),
-- scored_at (fd_scores), raised_at and notified_at (fd_frauds). A latency is
-- therefore "how long after the payment did the chain know", which is what
-- the analyst waits for.
--
-- THE STREAM ONLY: a transaction of a stream batch (fd_stream_batches). The
-- historical load is dated by a 2019 calendar and would make every latency
-- read in years.
--
-- THE FIRST SCORE: min(scored_at) over the model versions, because a later
-- model scoring the same transaction again says nothing about the delay the
-- analyst saw.
--
-- NOTIFIED IS NOT RAISED. Past the declared capacity (scoring.alert_capacity_per_day) an alert is
-- raised and withheld; its notification latency then measures the capacity,
-- not the chain. Both are returned, and the page says which is which.
--
-- THE PEAK HOUR: the busiest clock hour of the window, by payments, so the
-- reader compares a mean with what the chain met at its worst.
--
-- Parameters: hours.
WITH window_ AS (
    SELECT now() - make_interval(hours => %(hours)s) AS start_, now() AS end_
),
paid AS (
    SELECT t.txn_id, t.txn_ts, t.ingested_at
      FROM fd_transactions t
      JOIN fd_stream_batches b ON b.batch_id = t.batch_id
     WHERE t.txn_ts >= (SELECT start_ FROM window_)
       AND t.txn_ts <  (SELECT end_ FROM window_)
),
staged AS (
    SELECT p.txn_ts,
           extract(epoch FROM p.ingested_at - p.txn_ts)    AS stored_s,
           extract(epoch FROM s.first_scored - p.txn_ts)   AS scored_s,
           extract(epoch FROM f.raised_at - p.txn_ts)      AS raised_s,
           extract(epoch FROM f.notified_at - p.txn_ts)    AS notified_s
      FROM paid p
      LEFT JOIN LATERAL (SELECT min(scored_at) AS first_scored
                           FROM fd_scores s WHERE s.txn_id = p.txn_id) s ON true
      LEFT JOIN fd_frauds f ON f.txn_id = p.txn_id
)
SELECT count(*)                                                       AS payments,
       (SELECT coalesce(max(n), 0) FROM (
            SELECT count(*) AS n FROM staged
             GROUP BY date_trunc('hour', txn_ts)) h)                  AS peak_hour,
       count(stored_s)                                                AS stored,
       percentile_cont(0.5)  WITHIN GROUP (ORDER BY stored_s)          AS stored_median_s,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY stored_s)          AS stored_p95_s,
       count(scored_s)                                                AS scored,
       percentile_cont(0.5)  WITHIN GROUP (ORDER BY scored_s)          AS scored_median_s,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY scored_s)          AS scored_p95_s,
       count(raised_s)                                                AS raised,
       percentile_cont(0.5)  WITHIN GROUP (ORDER BY raised_s)          AS raised_median_s,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY raised_s)          AS raised_p95_s,
       count(notified_s)                                              AS notified,
       percentile_cont(0.5)  WITHIN GROUP (ORDER BY notified_s)        AS notified_median_s,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY notified_s)        AS notified_p95_s
  FROM staged;
