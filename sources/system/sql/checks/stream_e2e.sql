-- The end-to-end check of the `since` client (B32-L1B, step 8). Read by hand:
--   .\fd-manager.ps1 psql   then   \i /work/sql/checks/stream_e2e.sql
-- Block: B32.
-- Lot: B32-L1B.
-- Competency: B32-C2, B32-C4.
-- Covers: B32-EE3-01, B32-EC4-03, B32-EI4-01.
--
-- Only the rows written under the `since` contract are counted: their envelope
-- carries since_ms (stream.Reading.as_payload). Rows of the former API, left in
-- a local raw zone, have none and stay out of every figure.

\echo '1. Ce qui a ete recu : lignes, premiere et derniere current_time, appels'
SELECT count(*)                                                AS lignes_recues,
       count(DISTINCT payload ->> 'trans_num')                 AS trans_num_distincts,
       to_timestamp(min((payload ->> 'server_ms')::bigint) / 1000.0) AS premiere,
       to_timestamp(max((payload ->> 'server_ms')::bigint) / 1000.0) AS derniere,
       count(DISTINCT batch_id)                                AS lots
  FROM fd_raw_events
 WHERE source = 'current-transactions'
   AND payload ? 'since_ms';

\echo '2. Doublons : un trans_num recu deux fois (attendu : aucune ligne)'
SELECT payload ->> 'trans_num' AS trans_num, count(*) AS fois
  FROM fd_raw_events
 WHERE source = 'current-transactions'
   AND payload ? 'since_ms'
 GROUP BY 1
HAVING count(*) > 1
 LIMIT 10;

\echo '3. Suffixe de tour : trans_num sans -r<n> (attendu : 0)'
SELECT count(*) AS sans_suffixe
  FROM fd_raw_events
 WHERE source = 'current-transactions'
   AND payload ? 'since_ms'
   AND payload ->> 'trans_num' !~ '-r[0-9]+$';

\echo '4. Continuite : chaque lot repart de la derniere current_time du lot precedent'
\echo '   (since_demande = derniere_precedente ; attendu : 0 ecart, sauf un 422 signale)'
WITH lots AS (
    SELECT batch_id,
           min((payload ->> 'since_ms')::bigint)  AS since_demande,
           max((payload ->> 'server_ms')::bigint) AS derniere
      FROM fd_raw_events
     WHERE source = 'current-transactions'
       AND payload ? 'since_ms'
     GROUP BY batch_id
)
SELECT count(*) FILTER (WHERE since_demande <> precedente) AS ecarts,
       count(*)                                            AS lots_compares
  FROM (SELECT since_demande,
               lag(derniere) OVER (ORDER BY since_demande, derniere) AS precedente
          FROM lots) l
 WHERE precedente IS NOT NULL;

\echo '5. Quarantaine du flux, par motif (BEFORE_SINCE et CLOCK_IMPLAUSIBLE attendus a 0)'
SELECT q.reason_code, count(DISTINCT (q.batch_id, q.line_no)) AS lignes
  FROM fd_quarantine q
 WHERE EXISTS (SELECT 1 FROM fd_raw_events r
                WHERE r.batch_id = q.batch_id
                  AND r.source = 'current-transactions'
                  AND r.payload ? 'since_ms')
 GROUP BY 1
 ORDER BY 2 DESC;

\echo '6. Executions de dag_ingest des 3 dernieres heures : lues, duree, etat'
SELECT state,
       count(*)                                  AS executions,
       count(*) FILTER (WHERE n_read = 0)        AS vides,
       max(n_read)                               AS lues_max,
       round(avg(duration_s), 1)                 AS duree_moy_s,
       max(duration_s)                           AS duree_max_s
  FROM fd_pipeline_runs
 WHERE dag_id IN ('dag_ingest', 'ingest_once')
   AND started_at > now() - interval '3 hours'
 GROUP BY state;

\echo '7. Les executions les plus longues (le rattrapage par lots de max_rows_per_run)'
SELECT started_at, n_read, n_rejected, duration_s, state
  FROM fd_pipeline_runs
 WHERE dag_id = 'dag_ingest'
   AND started_at > now() - interval '3 hours'
 ORDER BY duration_s DESC NULLS LAST
 LIMIT 8;

\echo '8. Signaux du producteur sur le canal d''exploitation (stream)'
SELECT sent_at, state, detail
  FROM fd_ops_notifications
 WHERE control = 'stream'
 ORDER BY sent_at DESC
 LIMIT 10;

\echo '9. Point de reprise que la prochaine execution demandera'
SELECT (payload ->> 'server_ms')::bigint                   AS since_suivant,
       to_timestamp((payload ->> 'server_ms')::bigint / 1000.0) AS soit
  FROM fd_raw_events
 WHERE source = 'current-transactions'
   AND (payload ->> 'server_ms')::bigint
       <= (payload ->> 'our_ms')::bigint
          + coalesce((payload ->> 'latency_ms')::bigint, 0) + 120000
 ORDER BY (payload ->> 'server_ms')::bigint DESC
 LIMIT 1;

\echo '10. Le plan de cette lecture utilise-t-il l''index ? (Index Scan Backward attendu)'
EXPLAIN SELECT (payload ->> 'server_ms')::bigint
  FROM fd_raw_events
 WHERE source = 'current-transactions'
   AND (payload ->> 'server_ms')::bigint
       <= (payload ->> 'our_ms')::bigint
          + coalesce((payload ->> 'latency_ms')::bigint, 0) + 120000
 ORDER BY (payload ->> 'server_ms')::bigint DESC
 LIMIT 1;
