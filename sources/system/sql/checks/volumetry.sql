-- Measured storage volume per store. Feeds B32-EC1-03, which can only be satisfied
-- once the data is actually loaded.
-- Block: B3.
-- Lot: B3-L8.
-- Competency: B32-C1.
-- Covers: B32-EC1-01, B32-EC1-03.

SELECT c.relname                                     AS store,
       to_char(c.reltuples::bigint, 'FM999G999G999')  AS estimated_rows,
       pg_size_pretty(pg_total_relation_size(c.oid))  AS total_size,
       pg_size_pretty(pg_indexes_size(c.oid))         AS of_which_indexes
FROM   pg_class c
JOIN   pg_namespace n ON n.oid = c.relnamespace
WHERE  n.nspname = 'public'
  AND  c.relkind = 'r'
  AND  c.relname LIKE 'fd\_%'
ORDER BY pg_total_relation_size(c.oid) DESC;
