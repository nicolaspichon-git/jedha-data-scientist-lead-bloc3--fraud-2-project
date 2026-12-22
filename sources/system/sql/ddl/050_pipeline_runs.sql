-- Run journal, queryable.
-- Block: B3.
-- Lot: B3-L7.
-- Competency: B32-C4.
-- Covers: B32-EC4-01.
--
-- The counter-closure constraint puts the B3-L2 acceptance criterion in the
-- database: n_read = n_valid + n_rejected stops being a test to remember and
-- becomes a structural impossibility.

-- A RUN IS (dag_id, run_id), NOT run_id (B32-L3, 21 December 2026). Airflow's
-- run_id is unique WITHIN its DAG only -- its own dag_run table is unique on the
-- pair -- and it is built from the logical date: scheduled__2026-12-16T05:00
-- names a run of dag_ingest AND a run of dag_daily. Keyed on run_id alone, the
-- journal let dag_daily open and close dag_ingest's row of 05:00 every
-- morning: no dag_daily row from the 16th, a 24-hour "duration" on one
-- dag_ingest run a day, and the purge of the 27th would have done the same.
-- Found by the dashboard's durations (L3/2). Every key, every WHERE and every
-- reference to a run carries its DAG since.

CREATE TABLE IF NOT EXISTS fd_pipeline_runs (
    run_id     text        NOT NULL,
    dag_id     text        NOT NULL,
    batch_id   uuid,
    started_at timestamptz NOT NULL,
    ended_at   timestamptz,
    duration_s numeric(12,3),
    state      text        NOT NULL CHECK (state IN ('running', 'success', 'failed')),
    n_read     bigint,
    n_valid    bigint,
    n_rejected bigint,
    digests    jsonb CHECK (digests IS NULL OR jsonb_typeof(digests) = 'object'),
    CONSTRAINT fd_pipeline_runs_counters_close
        CHECK (n_read IS NULL
               OR n_read = coalesce(n_valid, 0) + coalesce(n_rejected, 0)),
    CONSTRAINT fd_pipeline_runs_pkey PRIMARY KEY (dag_id, run_id)
);

-- B3-S5/B3-Q1: the fingerprint of what a run wrote, STORED. Before this column the
-- digests were only written to the Airflow log, which is neither backed up nor
-- protected, and which rotates (retention.airflow_logs_days). The day B3-S5 purges
-- the raw zone and the logs turn over, nothing would say what a batch held.
--
--   {"raw_batch": {"batch_id": ..., "rows": N, "digest": md5, "origin": ...},
--    "stores":    {"fd_transactions": {"rows": N, "digest": md5}, ...}}
--
-- raw_batch is taken by EVERY writer of the raw zone, right after it writes,
-- and the purge refuses a batch that has none (fraud/runs.py, refusal()).
-- stores is the digest of the exploited layer, taken by the historical load.
--
-- Declared twice on purpose, like f_home_distance_km: once in CREATE TABLE for
-- a fresh database, once here for an existing one. Additive, no reset needed.
ALTER TABLE fd_pipeline_runs
    ADD COLUMN IF NOT EXISTS digests jsonb
    CHECK (digests IS NULL OR jsonb_typeof(digests) = 'object');

-- THE KEY OF A JOURNAL BUILT BEFORE 21 DECEMBER 2026: (run_id) becomes
-- (dag_id, run_id). Replayable: done once, then the key already has two
-- columns and nothing happens. The rows already there are unique on the pair,
-- since they were unique on run_id. Brief exclusive lock: `init` runs with the
-- stream paused (README, "Redéployer").
DO $$
BEGIN
    IF (SELECT array_length(conkey, 1) FROM pg_constraint
         WHERE conrelid = 'fd_pipeline_runs'::regclass AND contype = 'p') = 1 THEN
        ALTER TABLE fd_pipeline_runs DROP CONSTRAINT fd_pipeline_runs_pkey;
        ALTER TABLE fd_pipeline_runs
            ADD CONSTRAINT fd_pipeline_runs_pkey PRIMARY KEY (dag_id, run_id);
        RAISE NOTICE 'fd_pipeline_runs : cle (run_id) remplacee par (dag_id, run_id)';
    END IF;
END
$$;
