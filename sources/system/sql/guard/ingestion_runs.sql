-- How the ingestion runs ended, and when the last ones did.
-- Block: B3.
-- Lot: B3-M1.
-- Competency: B32-C3, B32-C5.
-- Covers: B32-EC3-02, B32-EC4-03.
--
-- Read by fraud/guard.py before a training: a success older than the last
-- failure means the window may be truncated.
SELECT count(*)                                         AS runs_total,
       count(*)      FILTER (WHERE state = 'success')   AS runs_success,
       count(*)      FILTER (WHERE state = 'failed')    AS runs_failed,
       max(ended_at) FILTER (WHERE state = 'success')   AS last_success,
       max(ended_at) FILTER (WHERE state = 'failed')    AS last_failure
FROM   fd_pipeline_runs;
