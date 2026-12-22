-- How long each journalled DAG takes: median, 95th percentile and maximum of
-- its successful runs over a sliding window. Read by the dashboard (B32-L3).
-- Block: B32.
-- Lot: B32-L3.
-- Competency: B32-C4.
-- Covers: B32-EC3-05, B32-EC4-03.
--
-- THE JOURNAL, NOT AIRFLOW'S DATABASE. fd_pipeline_runs is what the pipeline
-- writes about itself, in the business database the dashboard may read; the
-- dashboard holds no access to Airflow's metadata. The DAGs that journal their
-- runs are the ones that move data: dag_ingest, dag_daily, dag_purge,
-- dag_load_history. dag_train, dag_ingest_verdicts and dag_watch do not: their
-- durations are in Airflow's own views.
--
-- SUCCESSES ONLY FOR THE DURATIONS. A failed run stops anywhere -- at the
-- first task or at its timeout -- and its length says nothing about the
-- chain's speed; it is counted beside them instead. duration_s is written by
-- runs.finish() from the server's clock, so a run still in flight has none.
--
-- A RETRIED RUN COUNTS FROM ITS FIRST START TO ITS LAST END: runs.start keeps
-- started_at when a task is retried, so a run cleared the next day reads as a
-- day. The page shows the median and the p95, which a few such runs barely
-- move; max_s stays in the query for the operator who asks it here.
--
-- percentile_cont: an interpolated percentile, so a DAG with one run in the
-- window shows that run as its median and its p95 alike, which is honest.
--
-- THE LAST SUCCESS BESIDE THE PERCENTILES: over a week a daily DAG has seven
-- runs and a weekly one a single run, too few for a percentile to mean much.
-- last_s says what the last run took, and last_ended_at when it ended.
--
-- Parameters: hours.
SELECT dag_id,
       count(*) FILTER (WHERE state <> 'running')                  AS runs,
       count(*) FILTER (WHERE state = 'failed')                    AS failed,
       percentile_cont(0.5)  WITHIN GROUP (ORDER BY duration_s)
                              FILTER (WHERE state = 'success')      AS median_s,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_s)
                              FILTER (WHERE state = 'success')      AS p95_s,
       max(duration_s)        FILTER (WHERE state = 'success')      AS max_s,
       (array_agg(duration_s ORDER BY started_at DESC)
                              FILTER (WHERE state = 'success'))[1]  AS last_s,
       (array_agg(ended_at ORDER BY started_at DESC)
                              FILTER (WHERE state = 'success'))[1]  AS last_ended_at
  FROM fd_pipeline_runs
 WHERE started_at >= now() - make_interval(hours => %(hours)s)
 GROUP BY dag_id
 ORDER BY dag_id;
