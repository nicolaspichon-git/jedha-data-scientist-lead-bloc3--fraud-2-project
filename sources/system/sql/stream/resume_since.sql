-- The resume point of the stream: the largest current_time already received.
-- Block: B32.
-- Lot: B32-L1B.
-- Competency: B32-C2.
-- Covers: B32-EE3-01.
--
-- Read by fraud/stream.py (resume_since). No row when the raw zone holds none
-- of the stream yet; the caller then falls back to T0 (realtime.start_since).
--
-- FROM THE RAW ZONE, AND NOT FROM fd_transactions. The raw zone is what was
-- RECEIVED, quarantined readings included: a reading refused by validation was
-- still delivered, and asking for it again would only refuse it again. Nothing
-- else holds the position, so a rerun or a restart recomputes it from here.
--
-- server_ms IS current_time, stored as a number by Reading.as_payload.
--
-- A ROW FROM THE FUTURE IS SKIPPED (step 4 of B32-L1B): one whose current_time
-- lies beyond its own call -- our_ms plus the call's latency plus the clock
-- tolerance -- is the row checks.check_clock refuses as CLOCK_IMPLAUSIBLE.
-- Taken as the resume point it would make the next since jump over every
-- transaction due before it. Applied here, on the raw zone, and not by
-- reading the quarantine: the position must not depend on whether the
-- validation of that batch has run yet.
--
-- ORDER BY ... DESC LIMIT 1 AND NOT max(): the index is then walked from the
-- top and the first row inside the bound ends the read -- one row in the
-- normal case. A max() with that filter would read every row of the stream.
--
-- THE SOURCE IS WRITTEN AS A LITERAL, not passed as a parameter: the partial
-- index fd_raw_events_stream_time_idx (sql/ddl/010_raw_events.sql) is usable
-- only when the planner can prove the predicate, and a literal it always can.
-- tests/test_resume.py holds the literal equal to fraud.stream.SOURCE and the
-- expression equal to the index's. Without the index this is a scan of the
-- 1.3 million historical rows on every run.
SELECT (payload ->> 'server_ms')::bigint AS last_ms
FROM   fd_raw_events
WHERE  source = 'current-transactions'
  AND  (payload ->> 'server_ms')::bigint
       <= (payload ->> 'our_ms')::bigint
          + coalesce((payload ->> 'latency_ms')::bigint, 0)
          + %(tolerance_ms)s
ORDER  BY (payload ->> 'server_ms')::bigint DESC
LIMIT  1
