-- How long one DAG's runs took, hour by hour: median and 95th percentile of its
-- successes. The history chart of the operations page (B32-L3).
-- Block: B32.
-- Lot: B32-L3.
-- Competency: B32-C4.
-- Covers: B32-EC3-05.
--
-- A RUN LONGER THAN THE DAG'S OWN LIMIT IS NOT ONE EXECUTION. Airflow cuts a run
-- at dagrun_timeout, so a success beyond it was cleared and started again
-- hours later -- the six batches of 17 December -- or is one of the five rows
-- another DAG closed before the key of the journal was corrected (16 to 20
-- December, README). They are counted, in set_aside, and left out of the
-- percentiles: an hour holds 60 runs, and one of them would move its p95.
--
-- Whole hours only, one row per hour, as in stream_history.sql.
--
-- Parameters: start, dag_id, limit_s.
WITH bounds AS (
    SELECT date_trunc('hour', %(start)s::timestamptz) AS start_,
           date_trunc('hour', now())                  AS end_
),
runs AS (
    SELECT date_trunc('hour', started_at) AS hour,
           percentile_cont(0.5)  WITHIN GROUP (ORDER BY duration_s)
               FILTER (WHERE duration_s <= %(limit_s)s) AS median_s,
           percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_s)
               FILTER (WHERE duration_s <= %(limit_s)s) AS p95_s,
           count(*) FILTER (WHERE duration_s > %(limit_s)s) AS set_aside
      FROM fd_pipeline_runs
     WHERE dag_id = %(dag_id)s
       AND state = 'success'
       AND started_at >= (SELECT start_ FROM bounds)
       AND started_at <  (SELECT end_ FROM bounds)
     GROUP BY 1
)
SELECT h.hour,
       r.median_s,
       r.p95_s,
       coalesce(r.set_aside, 0) AS set_aside
  FROM bounds
 CROSS JOIN LATERAL generate_series(bounds.start_,
                                    bounds.end_ - interval '1 hour',
                                    interval '1 hour') AS h(hour)
  LEFT JOIN runs r ON r.hour = h.hour
 ORDER BY h.hour;
