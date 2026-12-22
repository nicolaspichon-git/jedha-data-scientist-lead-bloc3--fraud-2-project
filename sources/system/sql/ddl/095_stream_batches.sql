-- The progress of each STREAM batch: received, typed, scored -- or set aside.
-- Block: B32.
-- Lot: B32-L4B.
-- Competency: B32-C2, B32-C4.
-- Covers: B32-EC4-03, B32-EC5-04, B32-EC5-05.
--
-- WHY A TABLE OF ITS OWN. Until L4B each dag_ingest run processed ITS batch and
-- nothing else: a run that failed after writing the raw zone left a batch that
-- the next run never looked at (it resumes from the last transaction RECEIVED),
-- and that features.apply_batch then refused to type once a later batch
-- existed. The raw zone becomes a queue (option A, decided 17 December 2026):
-- every run types the batches still waiting, oldest first, and stops at the
-- first failure. A queue needs to know what is waiting, and that is this table.
--
-- NOT fd_pipeline_runs. Its state belongs to a RUN, and a Clear in Airflow
-- rewrites it: on 17 December the six runs blocked by the full system disk
-- were cleared, re-run and closed 'success', and the journal no longer said
-- that their batches had waited an hour and a half. Progress is a fact about
-- the BATCH, written when the work is done, and only moved forward.
--
-- THE STREAM ONLY. The historical batch (dag_load_history) is typed and never
-- scored by design; it has no row here, so it can never look pending.
--
-- One row per batch that brought at least one line: an empty answer of the
-- producer writes nothing to the raw zone, and there is nothing to wait for.
--
--   received_at  the batch was written to the raw zone (by poll, same commit)
--   typed_at     validated, typed and given its features -- or all of its
--                lines quarantined: nothing left to type
--   scored_at    every transaction of the batch holds a score
--   skipped_at   SET ASIDE BY THE OPERATOR, with its reason: a batch that fails
--                every time would otherwise hold the whole queue. Never by the
--                pipeline itself.
--
-- Replayable, like the rest of sql/ddl: applied by `fd-manager init`. The rows
-- of the batches received before this table existed are written by
-- sql/maintenance/070_backfill_stream_batches.sql, from what the tables hold.

CREATE TABLE IF NOT EXISTS fd_stream_batches (
    batch_id     uuid        PRIMARY KEY,
    received_at  timestamptz NOT NULL,
    n_lines      integer     NOT NULL CHECK (n_lines > 0),
    typed_at     timestamptz,
    scored_at    timestamptz,
    skipped_at   timestamptz,
    skip_reason  text,
    -- Scored means scored after typing: a score needs the typed row.
    CONSTRAINT fd_stream_batches_scored_after_typed
        CHECK (scored_at IS NULL OR typed_at IS NOT NULL),
    -- Set aside, then always said why, and the reason is not blank.
    CONSTRAINT fd_stream_batches_skip_has_reason
        CHECK ((skipped_at IS NULL) = (skip_reason IS NULL)),
    CONSTRAINT fd_stream_batches_skip_reason_not_blank
        CHECK (skip_reason IS NULL OR btrim(skip_reason) <> '')
);

-- THE QUEUE, oldest first: what the typing takes at each run. Partial, so it
-- holds the few batches waiting and not the 1,440 a day that are done.
CREATE INDEX IF NOT EXISTS fd_stream_batches_to_type_idx
    ON fd_stream_batches (received_at)
    WHERE typed_at IS NULL AND skipped_at IS NULL;

-- What the scoring still owes.
CREATE INDEX IF NOT EXISTS fd_stream_batches_to_score_idx
    ON fd_stream_batches (received_at)
    WHERE typed_at IS NOT NULL AND scored_at IS NULL AND skipped_at IS NULL;

-- The ingesting role records progress and nothing else. It inserts the row
-- when it writes the raw zone and moves typed_at and scored_at forward; it
-- cannot set a batch aside, rewrite when it was received, or delete a row.
-- Setting aside is the operator's act, under the owner (fd-manager).
GRANT SELECT, INSERT ON fd_stream_batches TO fd_ingest;
GRANT UPDATE (typed_at, scored_at) ON fd_stream_batches TO fd_ingest;
REVOKE DELETE, TRUNCATE ON fd_stream_batches FROM fd_ingest;

GRANT SELECT ON fd_stream_batches TO fd_report;

-- The dashboard reads it too (the volume invariant of pipeline_health.sql):
-- granted in 140_dashboard_role.sql with the other tables of its pages, which
-- is why this file is numbered before it.
