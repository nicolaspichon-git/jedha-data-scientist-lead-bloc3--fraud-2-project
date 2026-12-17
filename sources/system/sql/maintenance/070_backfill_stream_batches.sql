-- The progress of the stream batches received BEFORE fd_stream_batches existed.
-- Block: B32.
-- Lot: B32-L4B.
-- Competency: B32-C2, B32-C4.
-- Covers: B32-EC4-03, B32-EC5-04.
--
-- READ FROM THE TABLES, NOT ASSUMED. For every stream batch of the raw zone:
--   received   min(ingested_at) of its raw lines;
--   typed      it has transactions (typing and features commit together, so
--              one row means all of them), or every one of its lines is in
--              quarantine: nothing was left to type;
--   scored     typed, and none of its transactions lacks a score (any model
--              version); a batch with no transaction is scored when typed.
--
-- THE ORPHANS OF BEFORE L4B ARE SET ASIDE, SAID. A stream batch that was never
-- typed, received before the latest typed one, is exactly the defect L4B
-- removes: features.apply_batch refuses it, since later transactions exist,
-- so the new queue would stop on it at every run, forever. It is set aside
-- with its reason, visible in the table, instead of being left to block the
-- queue or silently dropped. A batch received AFTER the latest typed one is
-- genuinely waiting, and stays in the queue.
--
-- REPLAYABLE AND MONOTONIC: rows are inserted when missing, stages are filled
-- when empty and never cleared. Run it with dag_ingest PAUSED -- in the
-- deployment of L4B, between the old code and the new one, so that the
-- batches the old code processed are recorded as processed.
--
-- Applied by `.\fd-manager.ps1 init`, after the DDL.

DO $$
DECLARE
    inserted  integer;
    typed     integer;
    scored    integer;
    set_aside integer;
    waiting   integer;
BEGIN
    WITH lots AS (
        SELECT batch_id, min(ingested_at) AS received_at, count(*) AS n_lines
          FROM fd_raw_events
         WHERE source = 'current-transactions'
         GROUP BY batch_id
    )
    INSERT INTO fd_stream_batches (batch_id, received_at, n_lines)
    SELECT batch_id, received_at, n_lines FROM lots
    ON CONFLICT (batch_id) DO NOTHING;
    GET DIAGNOSTICS inserted = ROW_COUNT;

    -- Typed: transactions present, or every line quarantined. Aggregated per
    -- table BEFORE joining (sql/checks/raw_batches.sql says why).
    WITH txn AS (
        SELECT batch_id, max(ingested_at) AS at
          FROM fd_transactions
         WHERE batch_id IN (SELECT batch_id FROM fd_stream_batches
                             WHERE typed_at IS NULL)
         GROUP BY batch_id
    ), quarantined AS (
        SELECT batch_id, count(DISTINCT line_no) AS lines, max(rejected_at) AS at
          FROM fd_quarantine
         WHERE batch_id IN (SELECT batch_id FROM fd_stream_batches
                             WHERE typed_at IS NULL)
         GROUP BY batch_id
    )
    UPDATE fd_stream_batches b
       SET typed_at = coalesce(t.at, q.at)
      FROM fd_stream_batches s
      LEFT JOIN txn t         ON t.batch_id = s.batch_id
      LEFT JOIN quarantined q ON q.batch_id = s.batch_id
     WHERE b.batch_id = s.batch_id
       AND b.typed_at IS NULL
       AND (t.batch_id IS NOT NULL OR q.lines = s.n_lines);
    GET DIAGNOSTICS typed = ROW_COUNT;

    -- Scored: typed, and no transaction of the batch without a score.
    UPDATE fd_stream_batches b
       SET scored_at = coalesce(
               (SELECT max(sc.scored_at)
                  FROM fd_transactions t
                  JOIN fd_scores sc USING (txn_id)
                 WHERE t.batch_id = b.batch_id),
               b.typed_at)
     WHERE b.typed_at IS NOT NULL
       AND b.scored_at IS NULL
       AND NOT EXISTS (
               SELECT 1
                 FROM fd_transactions t
                WHERE t.batch_id = b.batch_id
                  AND NOT EXISTS (SELECT 1 FROM fd_scores sc
                                   WHERE sc.txn_id = t.txn_id));
    GET DIAGNOSTICS scored = ROW_COUNT;

    -- The orphans of before L4B: never typed, older than the latest typed.
    UPDATE fd_stream_batches b
       SET skipped_at  = now(),
           skip_reason = 'orphelin anterieur a L4B : jamais type, recu avant '
                         || 'le dernier lot type, donc refuse par '
                         || 'features.apply_batch (070_backfill_stream_batches)'
     WHERE b.typed_at IS NULL
       AND b.skipped_at IS NULL
       AND b.received_at < (SELECT max(received_at) FROM fd_stream_batches
                             WHERE typed_at IS NOT NULL);
    GET DIAGNOSTICS set_aside = ROW_COUNT;

    SELECT count(*) INTO waiting
      FROM fd_stream_batches
     WHERE skipped_at IS NULL AND (typed_at IS NULL OR scored_at IS NULL);

    RAISE NOTICE 'fd_stream_batches : % lot(s) ajoute(s), % type(s), % score(s), % ecarte(s) (orphelins anterieurs a L4B) ; % en attente',
        inserted, typed, scored, set_aside, waiting;
END
$$;
