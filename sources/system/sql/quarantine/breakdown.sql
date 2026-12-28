-- The rejects of a batch, per class and per reason.
-- Block: B3.
-- Lot: B3-L2.
-- Competency: B32-C4.
-- Covers: B32-EC4-04.
--
-- Two counts: a line with two defects holds two rows, one per reason.
SELECT reason_class,
       reason_code,
       count(*)                  AS rows,
       count(DISTINCT line_no)   AS lines
FROM   fd_quarantine
WHERE  batch_id = %(batch_id)s
GROUP  BY reason_class, reason_code
ORDER  BY rows DESC;
