-- How long each task of a DAG's latest run took, read in AIRFLOW's database.
-- Block: B32.
-- Lot: B32-L2.
-- Competency: B32-C4.
-- Covers: B32-EC3-04.
--
-- Why here and not in fd_pipeline_runs. The business table holds one duration
-- per run; Airflow holds one per task. Moving the business database to a
-- managed server (B32-L2) slows the tasks that write to it -- write_raw by
-- volume, the typing and feature tasks by round trips -- and only a per-task
-- figure shows which. Airflow's database stays on the local server whatever
-- POSTGRES_HOST says, so this file is played there, by its superuser.
--
-- The latest run, whatever its kind: a replay (replay -Batch) is a run of the
-- same DAG, and it is the way to time the transformations without the
-- download and the raw write, which a replay skips.
--
-- Variable: dag (psql -v dag=dag_load_history).

WITH last_run AS (
    SELECT run_id, run_type, state, start_date, end_date
    FROM   dag_run
    WHERE  dag_id = :'dag'
    ORDER  BY start_date DESC NULLS LAST
    LIMIT  1
)
SELECT run_id,
       run_type,
       state,
       to_char(start_date AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') || ' UTC' AS started,
       round(extract(epoch FROM coalesce(end_date, now()) - start_date)::numeric, 1)
           AS run_s,
       -- A run triggered on a paused DAG stays queued, without a start, for
       -- ever: shown here so that an empty table explains itself.
       (SELECT is_paused FROM dag WHERE dag_id = :'dag')        AS dag_paused
FROM   last_run;

WITH last_run AS (
    SELECT run_id
    FROM   dag_run
    WHERE  dag_id = :'dag'
    ORDER  BY start_date DESC NULLS LAST
    LIMIT  1
),
tasks AS (
    SELECT ti.task_id, ti.state, ti.try_number, ti.start_date,
           -- duration is NULL while a task runs: measured against now().
           coalesce(ti.duration,
                    extract(epoch FROM now() - ti.start_date))::numeric AS duration_s
    FROM   task_instance ti
    JOIN   last_run r ON r.run_id = ti.run_id
    WHERE  ti.dag_id = :'dag'
)
SELECT task_id,
       coalesce(state, 'none')                                  AS state,
       try_number                                               AS tries,
       to_char(start_date AT TIME ZONE 'UTC', 'HH24:MI:SS')     AS started_utc,
       round(duration_s, 1)                                     AS duration_s,
       round(100 * duration_s / nullif(sum(duration_s) OVER (), 0), 1) AS pct
FROM   tasks
ORDER  BY start_date NULLS LAST, task_id;
