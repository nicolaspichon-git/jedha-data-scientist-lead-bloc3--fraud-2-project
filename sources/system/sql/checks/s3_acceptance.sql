-- The acceptance criteria of B3-S3, lots B3-N1 to B3-N9. Every verdict must read OK.
-- Block: B3.
-- Lot: B3-N8.
-- Competency: B32-C1, B32-C4, B32-C5.
-- Covers: B32-EE1-01, B32-EE3-01, B32-EE1-03, B32-EI2-01, B32-EI2-02, B32-EI2-04, B32-EC3-02, B32-EC4-03, B32-EC4-06, B32-EC5-04, B32-EC5-05.
--
-- THE DECISIVE ONE IS THE BLIND BAND, criterion 9: every verdict of the stream
-- must sit exactly one declared delay after its transaction, and none may be
-- due yet. If a single verdict were due early, the withholding would be a
-- claim rather than a property -- and a model trained on a window overlapping
-- it would have read the future without any metric saying so.
--
-- THE MOST USEFUL ONE IS 13, and it is informative on purpose. The 45.1 alerts
-- a day are what tools/measure_capacity.py measured for the model in service
-- on the 91 replayed days (B32-L2B, recipe 5b663e68efa3); what the stream actually
-- produces is measured here. A large gap does not mean the pipeline is broken:
-- it means the stream does not resemble the test set, and therefore that B3-S2's
-- published metrics do not describe what is happening. That is the single most
-- valuable signal this file carries, so it is reported rather than enforced --
-- a criterion that failed on it would be refusing reality.
--
-- The expected values that come from governance.yml are written here as
-- LITERALS, mirroring the file. A duplication, and a deliberate one: an
-- acceptance check that read its expected value from the thing it checks would
-- verify nothing. The same reasoning as s2_acceptance.sql.
--
-- 100 = scoring.alert_capacity_per_day, the maximum (60 until B32-L2B)
-- 1   = verdicts.delay_days, in nominal mode (30 until B32-L2B)
--
-- B3-N9's own criteria sit at 20 to 22. The ones that read a FILE -- that no
-- transaction travelled on the operations channel -- are in tools/check_s3.py
-- beside the alert file's, because this file can only ask the database.

-- THE VERDICT MUST REACH THE SHELL, and until B3-N9 it did not. psql exits 0
-- whatever the column below says, and Invoke-Step reads only the exit code: so
-- `fd-manager check` walked past seven criteria of B3-S1 reading ECHEC and would
-- have printed "Tous les criteres passent". A green light that cannot turn red
-- is worse than no light, because somebody trusts it.
--
-- The rows therefore go to a temp table, are DISPLAYED first -- the operator
-- must see the table, not only an error -- and are then counted: RAISE
-- EXCEPTION makes psql exit non-zero under ON_ERROR_STOP=1.
--
-- TEMP and not dropped first: fd-manager runs each of these files through its
-- own `psql -f`, so there is one session per file and nothing to clean up. Two
-- files pasted into ONE session would fail on "already exists", which names
-- itself.

CREATE TEMP TABLE acceptance AS
WITH stream_runs AS (
    SELECT * FROM fd_pipeline_runs WHERE dag_id = 'dag_ingest'
),
stream_txn AS (
    SELECT t.*
    FROM   fd_transactions t
    WHERE  EXISTS (SELECT 1 FROM fd_raw_events r
                   WHERE  r.batch_id = t.batch_id
                     AND  r.source = 'current-transactions')
),
band AS (
    SELECT count(*)                                            AS verdicts,
           count(*) FILTER (WHERE g.label_ts > now())           AS not_due,
           count(DISTINCT g.label_ts - t.txn_ts)                AS distinct_delays,
           min(g.label_ts - t.txn_ts)                           AS delay
    FROM   fd_ground_truth g
    JOIN   stream_txn t ON t.txn_id = g.txn_id
),
scored AS (
    SELECT count(*)                                            AS rows_scored,
           count(*) FILTER (WHERE s.model_version IS NULL
                              OR s.model_version = '')          AS without_version,
           count(DISTINCT s.model_version)                      AS versions,
           count(*) FILTER (WHERE s.flagged)                    AS flagged
    FROM   fd_scores s
    JOIN   stream_txn t ON t.txn_id = s.txn_id
),
alerts AS (
    SELECT count(*)                                            AS raised,
           count(*) FILTER (WHERE notified_at IS NOT NULL)      AS notified,
           count(*) FILTER (WHERE notified_at IS NULL)          AS pending,
           count(*) FILTER (WHERE notified_at > now() - interval '24 hours')
                                                                AS notified_24h,
           count(DISTINCT txn_id)                               AS distinct_txn
    FROM   fd_frauds
),
window_24h AS (
    SELECT count(*)                                            AS txn_24h,
           min(txn_ts)                                          AS oldest,
           max(txn_ts)                                          AS newest
    FROM   stream_txn
    WHERE  txn_ts > now() - interval '24 hours'
),
criteria AS (
    -- B3-N1: the collector and the raw zone
    SELECT 1 AS ord, 'B3-N1 lots temps reel en zone brute' AS criterion,
           'au moins 1' AS expected,
           CASE WHEN (SELECT count(DISTINCT batch_id) FROM fd_raw_events
                      WHERE source = 'current-transactions') > 0
                THEN 'au moins 1' ELSE 'AUCUN' END AS actual
    UNION ALL
    SELECT 2, 'B3-N1 une execution par lot, jamais deux',
           '0 lot partage',
           CASE WHEN NOT EXISTS (
                    SELECT batch_id FROM stream_runs WHERE batch_id IS NOT NULL
                    GROUP BY batch_id HAVING count(*) > 1)
                THEN '0 lot partage' ELSE 'PARTAGE' END
    -- B3-N2: the counters close. The CHECK constraint already refuses otherwise,
    -- so this reads as a confirmation that the constraint was exercised.
    UNION ALL
    SELECT 3, 'B3-N2 compteurs fermes sur chaque execution',
           '0 ecart',
           CASE WHEN NOT EXISTS (
                    SELECT 1 FROM stream_runs
                    WHERE n_read IS NOT NULL
                      AND n_read <> n_valid + n_rejected)
                THEN '0 ecart' ELSE 'OUVERT' END
    UNION ALL
    -- THE SAME RULE AS sql/checks/abandoned_runs.sql, which is the point: two
    -- readings of one rule must not disagree. Before B3-Q6 this criterion
    -- rested on an age of five minutes while the tool that closes these runs
    -- asked Airflow, so `abandoned` could report nothing to do while this
    -- failed and an operator had no way out. B3-Q6 aligned both on dag_run.
    -- B32-L2 then gave Airflow a database of its own, which put dag_run out of
    -- reach from here. Both now rest on the age alone, and abandoned_runs.sql
    -- carries the reasoning.
    SELECT 4, 'B3-N7 aucune execution que personne ne peut fermer',
           '0',
           (SELECT count(*)::text FROM stream_runs r
             WHERE r.state = 'running'
               AND r.started_at < now() - interval '1 hour')
    -- AND WHAT IS OPEN ON EVERY DAG, reported and not enforced: this one is not
    -- restricted to dag_ingest, so a historical load or a hand-run tool that
    -- left a row behind shows up here even though criterion 4 cannot see it.
    UNION ALL
    SELECT 5, 'info executions ouvertes depuis plus d''une heure', 'mesure',
           (SELECT CASE WHEN count(*) = 0 THEN 'aucune'
                        ELSE count(*)::text || ' : '
                             || string_agg(dag_id, ', ' ORDER BY dag_id)
                   END
              FROM fd_pipeline_runs
             WHERE state = 'running'
               AND started_at < now() - interval '1 hour')
    -- B3-N3: no identifying column reaches the exploited layer. Checked against
    -- the catalogue, not against a list written here.
    UNION ALL
    SELECT 6, 'B3-N3 aucune colonne nominative dans fd_transactions',
           '0',
           (SELECT count(*)::text FROM information_schema.columns
            WHERE table_name = 'fd_transactions'
              AND column_name IN ('first','last','street','city','state','zip',
                                  'job','dob','gender','cc_num','lat','long',
                                  'is_fraud','label'))
    UNION ALL
    SELECT 7, 'B3-N3 aucune transaction du flux sans features',
           '0',
           (SELECT count(*)::text FROM stream_txn WHERE f_tx_count IS NULL)
    -- B3-N4: every scored row carries the version that scored it
    UNION ALL
    SELECT 8, 'B3-N4 transactions scorees sans version de modele',
           '0', (SELECT without_version::text FROM scored)
    UNION ALL
    SELECT 9, 'B3-N4 decision stockee conforme au seuil stocke',
           '0',
           (SELECT count(*)::text FROM fd_scores
            WHERE flagged <> (score >= threshold))
    -- B3-N6: THE BLIND BAND, measured in production
    UNION ALL
    -- MEASURED, NO LONGER REQUIRED TO BE 0 (B32-L2B). With a 24-hour delay the
    -- stream's verdicts fall due from its second day, and they are MEANT to:
    -- datasets.include_stream trains on them. Criterion 11 still holds the
    -- delay single, and dag_ingest_verdicts writes each verdict only once due.
    SELECT 10, 'info verdicts du flux deja echus (entrainables)',
           'mesure', (SELECT (verdicts - not_due)::text FROM band)
    UNION ALL
    SELECT 11, 'B3-N6 un seul delai de verdict',
           CASE WHEN (SELECT verdicts FROM band) = 0 THEN '0' ELSE '1' END,
           (SELECT distinct_delays::text FROM band)
    -- B3-N5: one alert per transaction, and the ceiling respected
    UNION ALL
    SELECT 12, 'B3-N5 alertes en double sur un txn_id',
           '0', (SELECT (raised - distinct_txn)::text FROM alerts)
    UNION ALL
    SELECT 13, 'B3-N5 notifications sur 24 h sous la capacite',
           'oui',
           CASE WHEN (SELECT notified_24h FROM alerts) <= 100
                THEN 'oui' ELSE 'DEPASSEE' END
    -- Informative. The figures any metric of B3-S2 must be read beside.
    UNION ALL
    SELECT 14, 'info alertes/jour observees contre 45.1 mesurees sur le flux rejoue',
           'mesure',
           CASE WHEN (SELECT txn_24h FROM window_24h) = 0 THEN 'pas de flux'
                ELSE round(86400.0 * (SELECT notified_24h + pending FROM alerts)
                           / GREATEST(1, extract(epoch FROM
                               (SELECT newest - oldest FROM window_24h))), 1)::text
                     || ' /jour' END
    UNION ALL
    SELECT 15, 'info transactions du flux sur 24 h', 'mesure',
           (SELECT txn_24h::text FROM window_24h)
    UNION ALL
    SELECT 16, 'info part signalee par le modele', 'mesure',
           CASE WHEN (SELECT rows_scored FROM scored) = 0 THEN 'rien de score'
                ELSE round(100.0 * (SELECT flagged FROM scored)
                           / (SELECT rows_scored FROM scored), 2)::text || ' %'
           END
    UNION ALL
    SELECT 17, 'info versions de modele ayant score le flux', 'mesure',
           (SELECT versions::text FROM scored)
    UNION ALL
    SELECT 18, 'info alertes levees / notifiees / en attente', 'mesure',
           (SELECT raised::text || ' / ' || notified::text || ' / '
                   || pending::text FROM alerts)
    UNION ALL
    SELECT 19, 'info bande aveugle : verdicts non echus', 'mesure',
           (SELECT not_due::text || ' sur ' || verdicts::text FROM band)
    UNION ALL
    SELECT 20, 'info delai de verdict constate', 'mesure',
           (SELECT COALESCE(delay::text, 'aucun verdict') FROM band)
    -- B3-N9: stage (3c), the controls and the operations channel. A control
    -- recorded under a name the code no longer knows would never transition
    -- again -- it would sit in the table as a state nobody computes, and the
    -- channel would go quiet about whatever that control used to watch.
    UNION ALL
    SELECT 21, 'B3-N9 controles enregistres hors des quatre declares',
           '0 inconnu',
           (SELECT count(*)::text || ' inconnu'
              FROM fd_ops_state
             WHERE control NOT IN ('freshness', 'empty_run',
                                   'rejection_rate', 'volume_invariant'))
    -- Informative and NOT a criterion, for the same reason as 13: a pipeline
    -- legitimately in alert would otherwise fail its own acceptance, and an
    -- acceptance check that fails on reality teaches people to ignore it.
    UNION ALL
    SELECT 22, 'info controles en alerte', 'mesure',
           (SELECT CASE WHEN count(*) = 0 THEN 'aucun'
                        ELSE string_agg(control, ', ' ORDER BY control) END
              FROM fd_ops_state WHERE state = 'alert')
    UNION ALL
    SELECT 23, 'info dernier changement d''etat notifie', 'mesure',
           (SELECT COALESCE(max(notified_at)::timestamp(0)::text,
                            'aucun : aucun controle n''a change d''etat')
              FROM fd_ops_state)
)
SELECT ord, criterion, expected, actual,
       CASE WHEN expected = 'mesure' THEN 'info'
            WHEN expected = actual THEN 'OK'
            ELSE '<<< ECHEC' END AS verdict
FROM   criteria;

SELECT criterion, expected, actual, verdict
FROM   acceptance
ORDER  BY ord;

DO $$
DECLARE
    failed int;
    names  text;
BEGIN
    SELECT count(*), string_agg(criterion, ' | ' ORDER BY ord)
      INTO failed, names
      FROM acceptance
     WHERE verdict LIKE '%ECHEC%';
    IF failed > 0 THEN
        RAISE EXCEPTION 'B3-S3 : % critere(s) en echec : %', failed, names
            USING HINT = 'Le tableau ci-dessus donne attendu et constate pour chacun.';
    END IF;
END $$;
