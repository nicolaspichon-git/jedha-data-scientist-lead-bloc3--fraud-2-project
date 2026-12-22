-- A stream batch is typed: run in the transaction that wrote its rows and features.
-- Block: B32.
-- Lot: B32-L4B.
-- Competency: B32-C2.
-- Covers: B32-EC5-04.
--
-- Read by fraud/backlog.py (mark_typed), which requires exactly one row: a
-- batch absent from the queue, or typed already, is refused there.
--
-- NOTHING TO SCORE IS READ FROM THE DATA: a batch with no transaction -- every
-- line in quarantine -- is scored the moment it is typed. Not from the count
-- the typing returned, which says what was INSERTED and would read 0 for rows
-- already present.

UPDATE fd_stream_batches b
   SET typed_at  = now(),
       scored_at = CASE WHEN EXISTS (SELECT 1 FROM fd_transactions t
                                      WHERE t.batch_id = b.batch_id)
                        THEN NULL ELSE now() END
 WHERE b.batch_id = %(batch_id)s
   AND b.typed_at IS NULL;
