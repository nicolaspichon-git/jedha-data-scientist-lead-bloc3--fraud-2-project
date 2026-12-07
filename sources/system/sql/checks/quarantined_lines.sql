-- The line numbers of a batch that went to the quarantine.
-- Block: B3.
-- Lot: B3-N7.
-- Competency: B32-C3.
-- Covers: B32-EC4-03, B32-EC5-04.
--
-- WHY IT IS READ BACK RATHER THAN CARRIED. Within one process the ingestion
-- knew which lines it had rejected and passed the set along. The DAG of B3-N7 has
-- no such luxury: Airflow passes JSON between tasks, and a set of line numbers
-- that crossed that boundary would be a second record of something the
-- quarantine table already holds -- and a second record is one too many.
--
-- DISTINCT, because the quarantine holds one row per line AND PER REASON:
-- UNIQUE (batch_id, line_no, reason_code). A line with two defects appears
-- twice, and skipping it twice would be harmless while counting it twice would
-- not.

SELECT DISTINCT line_no
FROM   fd_quarantine
WHERE  batch_id = %(batch_id)s
ORDER  BY line_no;
