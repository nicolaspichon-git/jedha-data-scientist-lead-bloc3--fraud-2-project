-- Every run our journal has left open, and whether anything can close it.
-- Block: B3, B32.
-- Lot: B3-N9 (revu en B3-Q6 et en B32-L2).
-- Competency: B32-C4.
-- Covers: B32-EC4-03.
--
-- READ ONLY. sql/maintenance/030_close_abandoned_runs.sql closes what may be
-- closed, and one looks before one touches.
--
-- Why a row gets stuck. fd_pipeline_runs is written as the facts become known,
-- so a run that dies between runs.start() and close_run leaves its row in
-- 'running' for ever.
--
-- Why that matters more than an untidy table. The guard of B3-M1 counts
-- state = 'success' and state = 'failed' to decide whether a window is healthy
-- enough to train on. A run in 'running' is in neither, so it is not a failure
-- the guard can see -- it is a run that silently never happened.
--
-- Airflow's verdict is no longer available here, by design. Until
-- B32-L2 this file joined dag_run: the project and Airflow shared one
-- database, so "Airflow says this run is over" was a fact one SELECT away.
-- B32-L2 moved Airflow's metadata into a database of its own, owned by
-- fd_airflow (sql/initdb/010_databases.sh creates it, docker-compose.yml points
-- Airflow at it), so that whoever can run a DAG holds no owner rights on the
-- fd_ tables. PostgreSQL does not join across databases, and reaching dag_run
-- again would mean dblink or postgres_fdw -- undoing a privilege boundary in
-- order to tidy a journal. (aia-ml4fd made the same move, and found the join
-- the day after, raising on its own guard.)
--
-- What closes a run now. The DAGs carry on_failure_callback=_mark_failed, which
-- calls runs.abandon(): every failure Airflow can report closes the journal at
-- the moment it happens, from inside the DAG, rather than being reconstructed
-- later from a join.
--
-- So one rule, an age, and what it costs. A row still 'running' is one no
-- callback closed: the container was killed -- which is what `docker compose
-- down` does -- or a hand-run tool opened it (tools/ingest_once.py, the digest
-- backfill of B3-Q1). One hour: thirty times the longest declared
-- dagrun_timeout of the minute DAG, and well beyond the longest historical load.
--
-- What is lost, said plainly: a run killed with its container, which Airflow
-- marks failed when it comes back, now waits up to an hour instead of being
-- closable at once. An operator who wants Airflow's own verdict in the
-- meantime reads it from `fd-manager status` or from the Airflow interface,
-- and not from this database.
--
-- And it stays one rule. Joining dag_run where it happens to exist and falling
-- back to an age where it does not would give two readings of one rule again,
-- which is the defect B3-Q6 was spent on: `abandoned` reported nothing to close
-- while the acceptance of B3-S3 counted one.
--
-- Every open run is listed, closable or not. The age decides the verdict and
-- never the WHERE: a filter there would hide the rows an operator most needs
-- to see.

SELECT r.run_id,
       r.dag_id,
       r.started_at::timestamp(0)      AS demarre_le,
       r.n_read,
       round(extract(epoch FROM now() - r.started_at) / 60)::text || ' min'
                                        AS age,
       CASE
         WHEN r.started_at < now() - interval '1 hour'
           THEN 'fermable : ouverte depuis plus d''une heure'
         ELSE 'attendre : moins d''une heure, elle peut etre en cours'
       END                              AS verdict
FROM   fd_pipeline_runs r
WHERE  r.state = 'running'
ORDER  BY r.started_at;
