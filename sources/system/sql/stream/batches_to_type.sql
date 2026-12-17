-- The stream batches still to type, OLDEST FIRST, within a number of lines.
-- Block: B32.
-- Lot: B32-L4B.
-- Competency: B32-C2.
-- Covers: B32-EC5-04, B32-EC5-05.
--
-- Read by fraud/backlog.py (to_type). The ORDER is the point: features are
-- computed batch by batch and features.apply_batch refuses a batch older than
-- the latest typed one, so the queue is typed in the order it was received.
--
-- THE CAP COUNTS THE LINES BEFORE EACH BATCH, so the first batch is always
-- offered, however large: a batch bigger than the cap would otherwise wait
-- for ever. realtime.max_rows_per_run is the cap, the same one that cuts a
-- catch-up into runs: a run never types more than a catch-up run would.
--
-- A set-aside batch is not offered; the partial index
-- fd_stream_batches_to_type_idx holds exactly the rows this reads.

SELECT batch_id
  FROM (SELECT batch_id, received_at,
               coalesce(sum(n_lines) OVER (ORDER BY received_at, batch_id
                                           ROWS BETWEEN UNBOUNDED PRECEDING
                                                    AND 1 PRECEDING), 0)
                   AS lines_before
          FROM fd_stream_batches
         WHERE typed_at IS NULL
           AND skipped_at IS NULL) waiting
 WHERE lines_before < %(max_rows)s
 ORDER BY received_at, batch_id;
