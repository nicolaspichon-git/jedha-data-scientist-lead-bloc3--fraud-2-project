-- The training set, at a cut-off, with its temporal split.
-- Block: B3.
-- Lot: B3-M3, B32-L2B.
-- Competency: B32-C2, B32-C5.
-- Covers: B32-EI5-01, B32-EI2-03, B32-EE2-02.
--
-- THE FILTER THAT MATTERS: g.label_ts <= %(cut_off)s, and NOT t.txn_ts.
--
-- A set filtered on the TRANSACTION date would hold verdicts that were not
-- known at the cut-off. The model would then benefit from later information,
-- the measured recall would be optimistic, and the whole deferred-verdict
-- mechanism would be neutralised. The blind band of one verdict delay before
-- the cut-off exists for this reason: it is not a loss, it is the honesty of
-- the arrangement.
--
-- TWO SOURCES, TWO LABELLING REGIMES (B32-L2B, from aia-ml4fd). Until then
-- every row was bounded by t.txn_ts < %(test_end)s, a date of 2020, while a
-- streamed transaction carries the replay time of 2026 -- so no streamed
-- verdict could ever enter a training set, and the weekly retraining refitted
-- on the same rows. governance datasets.include_stream records the decision.
--
--   * the HISTORICAL corpus is trustworthy only up to labels.horizon: past it
--     its rows may carry label = 0 because nobody labelled them. That bound
--     used to be carried by the cut-off, clamped to the horizon; the cut-off
--     is now free to be the present, so the bound is stated here, where it
--     applies to one source and not the other.
--   * the STREAM is labelled as it goes, by dag_ingest_verdicts, so the
--     cut-off above is the only bound it needs.
--
-- BY SOURCE AND NEVER BY A DATE. Telling the two apart by txn_ts would break
-- the day a corpus is replayed with recent timestamps -- which is exactly what
-- the producer does. fd_raw_events.source is what the ingestion itself wrote.
--
-- AND THE STREAM GOES TO train, NEVER TO test. A test set that moved with
-- every retraining would make the published figures incomparable from one
-- version to the next.
--
-- EXISTS AGAINST A SMALL SET, NEVER NOT IN. One scan of fd_raw_events gives
-- the batches of the stream (one per ingestion run); the EXISTS below are
-- semi-joins against that set. A NOT IN over a large set is what cost
-- aia-ml4fd a plan of 4.6e11 in the reconciliation of 19 November.
--
-- The features are read AS STORED. Nothing is recomputed from history here:
-- B3-S1 persisted them on purpose (B32-EE2-02) and B3-L4 proved both computation
-- modes agree, so training reads the very values scoring will read.
--
-- ORDER BY txn_ts, txn_id makes the output deterministic, so two builds of one
-- recipe produce the same rows in the same order.

WITH stream_batches AS (
    SELECT DISTINCT r.batch_id
    FROM   fd_raw_events r
    WHERE  r.source = %(stream_source)s
)
SELECT t.txn_id,
       t.txn_ts,
       t.amt,
       t.f_tx_count,
       t.f_avg_amount,
       t.f_home_distance_km,
       extract(hour   FROM t.txn_ts)::int  AS txn_hour,
       extract(isodow FROM t.txn_ts)::int  AS txn_weekday,
       t.category,
       g.label,
       CASE WHEN EXISTS (SELECT 1 FROM stream_batches b
                          WHERE b.batch_id = t.batch_id) THEN 'train'
            WHEN t.txn_ts < %(train_end)s                THEN 'train'
            ELSE 'test'
       END AS split,
       -- REPORTED AND NOT WRITTEN: fraud/build.py counts it and drops it before
       -- the Parquet, so "retrained on fresh data" comes with its denominator.
       EXISTS (SELECT 1 FROM stream_batches b
                WHERE b.batch_id = t.batch_id) AS from_stream
FROM   fd_transactions t
JOIN   fd_ground_truth g ON g.txn_id = t.txn_id
WHERE  g.label_ts <= %(cut_off)s
  AND  CASE
         WHEN EXISTS (SELECT 1 FROM stream_batches b
                       WHERE b.batch_id = t.batch_id)
           THEN %(include_stream)s
         ELSE t.txn_ts < %(test_end)s AND g.label_ts <= %(horizon)s
       END
ORDER  BY t.txn_ts, t.txn_id;
