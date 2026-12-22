-- Set a stream batch aside, with the operator's reason (B32-L4B).
-- Block: B32.
-- Lot: B32-L4B.
-- Competency: B32-C4.
-- Covers: B32-EC4-03, B32-EC5-04.
--
-- Run by fraud/backlog.py (set_aside) under the OWNER: fd_ingest holds no
-- grant on skipped_at nor skip_reason (sql/ddl/095_stream_batches.sql), so
-- the pipeline can never set a batch aside by itself.
--
-- Only a batch still waiting: one already set aside keeps its first reason,
-- one fully scored has nothing left to set aside. Nothing is deleted -- the
-- raw lines stay, the purge takes them at their declared age like any other.

UPDATE fd_stream_batches
   SET skipped_at  = now(),
       skip_reason = %(reason)s
 WHERE batch_id = %(batch_id)s
   AND skipped_at IS NULL
   AND scored_at IS NULL;
