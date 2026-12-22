-- The verdicts that fell, day by day, in the declared zone (B3-S6/B3-R10): the
-- series behind the performance page's chart. Section 3's counts, per day.
-- Block: B3.
-- Lot: B3-R10.
-- Competency: B32-C4.
-- Covers: B32-EE1-02, B32-EI5-01.
--
-- The day is label_ts's in the DECLARED zone, passed as a parameter: the
-- session's zone is UTC in the postgres image, and a verdict received at 00:30
-- in Paris belongs to that day, not to the previous one.
--
-- alerted is an EXISTS on fd_frauds, as in daily_verdicts.sql: the same
-- definition, so the days add up to the period.
--
-- fell is MATERIALIZED, as in daily_verdicts.sql and for the same reason:
-- inlined, the EXISTS is repeated in each FILTER that reads alerted, and over a
-- long period the cost estimate crosses jit_above_cost.
--
-- Parameters: window_start, window_end, zone.
WITH fell AS MATERIALIZED (
    SELECT (g.label_ts AT TIME ZONE %(zone)s::text)::date AS day,
           g.label,
           EXISTS (SELECT 1 FROM fd_frauds a WHERE a.txn_id = g.txn_id) AS alerted
      FROM fd_ground_truth g
     WHERE g.label_ts >= %(window_start)s
       AND g.label_ts <  %(window_end)s
)
SELECT day,
       count(*)                                       AS verdicts,
       count(*) FILTER (WHERE label)                  AS frauds,
       count(*) FILTER (WHERE alerted)                AS alerts,
       count(*) FILTER (WHERE alerted AND label)      AS true_positives,
       round(count(*) FILTER (WHERE alerted AND label)::numeric
             / nullif(count(*) FILTER (WHERE label), 0), 4)   AS recall_observed,
       round(count(*) FILTER (WHERE alerted AND label)::numeric
             / nullif(count(*) FILTER (WHERE alerted), 0), 4) AS precision_observed
  FROM fell
 GROUP BY day
 ORDER BY day;
