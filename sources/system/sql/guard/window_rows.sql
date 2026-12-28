-- How many transactions the dataset's window holds.
-- Block: B3.
-- Lot: B3-M1.
-- Competency: B32-C3, B32-C5.
-- Covers: B32-EC3-02, B32-EC4-03.
--
-- The end is excluded: it is the end of the test period, not the cut-off.
SELECT count(*) AS rows_in_window
FROM   fd_transactions
WHERE  txn_ts >= %(window_start)s
  AND  txn_ts <  %(window_end)s;
