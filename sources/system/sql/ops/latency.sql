-- Round-trip time to the business database, as the client sees it.
-- Block: B32.
-- Lot: B32-L2.
-- Competency: B32-C4.
--
-- Twenty-one SELECT 1, each timed by psql itself (\timing): the time between
-- sending a statement and receiving its answer, on an open connection --
-- connection set-up and TLS handshake are NOT counted. fd-manager drops the
-- first (warm-up) and reports min, median, p95 and max of the others.
--
-- The rows go to /dev/null (\o); the "Time: ... ms" lines do not, psql prints
-- them on its standard output, which is what fd-manager reads.
\o /dev/null
\timing on
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
SELECT 1;
\timing off
\o
