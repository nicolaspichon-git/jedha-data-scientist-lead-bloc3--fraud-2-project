-- The typed stream batches not yet scored, oldest first, within a number of lines.
-- Block: B32.
-- Lot: B32-L4B.
-- Competency: B32-C3.
-- Covers: B32-EC5-04, B32-EI2-03.
--
-- Read by fraud/backlog.py (to_score). NOT TIED TO A RUN: the scoring takes
-- whatever is typed and waiting, so a tracking server that was down holds
-- nothing up -- the typing went on, and the first run after its return scores
-- the backlog. Same cap as the typing (batches_to_type.sql), the first batch
-- always offered.

SELECT batch_id
  FROM (SELECT batch_id, received_at,
               coalesce(sum(n_lines) OVER (ORDER BY received_at, batch_id
                                           ROWS BETWEEN UNBOUNDED PRECEDING
                                                    AND 1 PRECEDING), 0)
                   AS lines_before
          FROM fd_stream_batches
         WHERE typed_at IS NOT NULL
           AND scored_at IS NULL
           AND skipped_at IS NULL) waiting
 WHERE lines_before < %(max_rows)s
 ORDER BY received_at, batch_id;
