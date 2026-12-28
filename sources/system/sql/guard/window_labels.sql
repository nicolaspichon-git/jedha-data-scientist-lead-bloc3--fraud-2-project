-- How many verdicts of the window are known, and how many are frauds.
-- Block: B3.
-- Lot: B3-M1.
-- Competency: B32-C3, B32-C5.
-- Covers: B32-EC3-02, B32-EC4-03.
--
-- known_until is the cut-off or the labelling horizon, whichever comes first
-- (fraud/guard.py): a verdict that fell later was not known at the cut-off.
SELECT count(*)                          AS labelled_rows,
       count(*) FILTER (WHERE g.label)   AS labelled_positives
FROM   fd_ground_truth g
WHERE  g.txn_ts   >= %(window_start)s
  AND  g.txn_ts   <  %(window_end)s
  AND  g.label_ts <= %(known_until)s;
