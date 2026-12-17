-- The state of one stream batch in the queue, for the operator (B32-L4B).
-- Block: B32.
-- Lot: B32-L4B.
-- Competency: B32-C4.
-- Covers: B32-EC4-03.
--
-- Read by fraud/backlog.py (state_of) before a batch is set aside: what the
-- operator is about to decide on, and whether this batch is the one at the
-- head of the queue -- the one every run stops on.

SELECT b.received_at, b.n_lines, b.typed_at, b.scored_at, b.skipped_at,
       b.skip_reason,
       b.batch_id = (SELECT w.batch_id
                       FROM fd_stream_batches w
                      WHERE w.skipped_at IS NULL
                        AND (w.typed_at IS NULL OR w.scored_at IS NULL)
                      ORDER BY w.received_at, w.batch_id
                      LIMIT 1) AS at_head
  FROM fd_stream_batches b
 WHERE b.batch_id = %(batch_id)s;
