-- A stream batch is scored when every one of its transactions holds a score.
-- Block: B32.
-- Lot: B32-L4B.
-- Competency: B32-C3.
-- Covers: B32-EC5-04.
--
-- Read by fraud/backlog.py (mark_scored). One row when the batch is done, none
-- when a transaction still lacks a score (any model version): the batch then
-- stays in the queue, visible, rather than being declared done.

UPDATE fd_stream_batches b
   SET scored_at = now()
 WHERE b.batch_id = %(batch_id)s
   AND b.typed_at IS NOT NULL
   AND b.scored_at IS NULL
   AND NOT EXISTS (SELECT 1
                     FROM fd_transactions t
                    WHERE t.batch_id = b.batch_id
                      AND NOT EXISTS (SELECT 1 FROM fd_scores s
                                       WHERE s.txn_id = t.txn_id));
