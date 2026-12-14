-- The acceptance criteria of B3-S2, lots B3-M0 to B3-M4. Every verdict must read OK.
-- Block: B3.
-- Lot: B3-M8.
-- Competency: B32-C1, B32-C2, B32-C5.
-- Covers: B32-EC2-01, B32-EC5-04, B32-EI5-01, B32-EI2-03.
--
-- The decisive ones are 4 to 6: the registered counts must match the rows whose
-- VERDICT WAS KNOWN at the cut-off -- the historical corpus within its labelling
-- horizon, and since B32-L2B the stream's verdicts on the train side. If the
-- build had filtered on the transaction date instead of label_ts, the counts
-- would be larger -- and the recall of the model trained on them would be
-- optimistic by exactly the difference.
--
-- test_end is derived from the split rule string rather than duplicated: the
-- rule is the recipe's identity, so reading it back is the only honest source.
--
-- The horizon is written here as a literal, mirroring labels.horizon in
-- governance.yml. A duplication, and a deliberate one: an acceptance check that
-- read its expected value from the thing it checks would verify nothing.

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
WITH latest AS (
    SELECT *,
           (split_part(split_rule, 'test<=', 2)::date + 1)::timestamptz  AS test_end,
           (split_part(split_part(split_rule, 'train<=', 2), ',', 1)::date + 1)::timestamptz
                                                                         AS train_end
    FROM   fd_datasets
    ORDER  BY created_at DESC
    LIMIT  1
),
-- TWO SOURCES SINCE B32-L2B (datasets.include_stream), counted as
-- sql/datasets/training_set.sql selects them: the historical corpus bounded by
-- its labelling horizon, the stream by the cut-off alone, and always on the
-- train side. Told apart by fd_raw_events.source, never by a date.
stream_batches AS (
    SELECT DISTINCT batch_id
    FROM   fd_raw_events
    WHERE  source = 'current-transactions'
),
labelled AS (
    SELECT t.txn_ts,
           (b.batch_id IS NOT NULL) AS from_stream
    FROM   latest l
    JOIN   fd_transactions t ON true
    JOIN   fd_ground_truth g ON g.txn_id = t.txn_id
    LEFT   JOIN stream_batches b ON b.batch_id = t.batch_id
    WHERE  g.label_ts <= l.cut_off
      AND  (b.batch_id IS NOT NULL
            OR (t.txn_ts < l.test_end
                AND g.label_ts <= '2020-06-21 03:59:46+00'::timestamptz))
),
known AS (
    SELECT
      count(*) FILTER (WHERE NOT r.from_stream
                         AND r.txn_ts <  l.train_end)   AS corpus_train,
      count(*) FILTER (WHERE NOT r.from_stream
                         AND r.txn_ts >= l.train_end)   AS corpus_test,
      count(*) FILTER (WHERE r.from_stream)              AS stream_train
    FROM   latest l, labelled r
),
criteria AS (
    SELECT 1 AS ord, 'B3-M0 jeux enregistres (>= 1)' AS criterion,
           'ok' AS expected,
           CASE WHEN count(*) >= 1 THEN 'ok' ELSE 'aucun' END AS actual
    FROM   fd_datasets
    UNION ALL
    SELECT 2, 'B3-M2 empreinte de recette sur 64 hexa', '64',
           length(recipe_digest)::text FROM latest
    UNION ALL
    -- Informative since B32-L2B: past the horizon, the cut-off is legitimate
    -- when the stream is a source, the historical rows being bounded by the
    -- horizon in the query -- which criteria 4 to 6 verify on the counts.
    SELECT 3, 'info coupure et horizon d''etiquetage', 'mesure',
           CASE WHEN cut_off <= '2020-06-21 03:59:46+00'::timestamptz
                THEN 'dans l''horizon'
                ELSE 'au-dela : historique borne par l''horizon, flux par la coupure'
           END
    FROM   latest
    UNION ALL
    SELECT 4, 'B3-M3 cote test = corpus etiquete du cote test',
           (SELECT corpus_test::text FROM known), n_test::text
    FROM   latest
    UNION ALL
    SELECT 5, 'B3-M3 cote train contient tout le corpus etiquete', 'oui',
           CASE WHEN l.n_train >= (SELECT corpus_train FROM known)
                THEN 'oui'
                ELSE 'NON : ' || l.n_train::text || ' < '
                     || (SELECT corpus_train::text FROM known)
           END
    FROM   latest l
    UNION ALL
    SELECT 6, 'B3-M3 cote train n''excede pas corpus + flux etiquete', 'oui',
           CASE WHEN l.n_train <= (SELECT corpus_train + stream_train FROM known)
                THEN 'oui'
                ELSE 'NON : ' || l.n_train::text || ' > '
                     || (SELECT (corpus_train + stream_train)::text FROM known)
           END
    FROM   latest l
    UNION ALL
    SELECT 7, 'B3-M4 regle de decoupage temporelle', 'oui',
           CASE WHEN split_rule LIKE 'temporal:%' THEN 'oui'
                ELSE 'NON : ' || split_rule END
    FROM   latest
    UNION ALL
    SELECT 8, 'B3-M4 positifs du cote entrainement (> 0)', 'ok',
           CASE WHEN n_train_pos > 0 THEN 'ok' ELSE 'AUCUN' END FROM latest
    UNION ALL
    SELECT 9, 'B3-M4 positifs du cote test (> 0)', 'ok',
           CASE WHEN n_test_pos > 0 THEN 'ok' ELSE 'AUCUN' END FROM latest
    UNION ALL
    SELECT 10, 'B3-M4 taux de base enregistres', 'ok',
           CASE WHEN base_rate_train > 0 AND base_rate_test > 0 THEN 'ok'
                ELSE 'MANQUANT' END FROM latest
    UNION ALL
    SELECT 11, 'B3-M4 aucune transaction des deux cotes', '0',
           CASE WHEN train_end <= test_end THEN '0' ELSE 'CHEVAUCHEMENT' END
    FROM   latest
    -- Informative, and the figures that must accompany any metric later.
    UNION ALL
    SELECT 12, 'info version du jeu', version, version FROM latest
    UNION ALL
    SELECT 13, 'info coupure', cut_off::text, cut_off::text FROM latest
    UNION ALL
    SELECT 14, 'info taux de base entrainement',
           round(100 * base_rate_train, 4)::text || ' %',
           round(100 * base_rate_train, 4)::text || ' %' FROM latest
    UNION ALL
    SELECT 15, 'info taux de base test',
           round(100 * base_rate_test, 4)::text || ' %',
           round(100 * base_rate_test, 4)::text || ' %' FROM latest
    UNION ALL
    SELECT 16, 'info features', array_length(features, 1)::text || ' colonnes',
           array_length(features, 1)::text || ' colonnes' FROM latest
)
-- An informative row (expected 'mesure') reads 'info', never ECHEC: its value
-- is a measurement, not a criterion -- as in s3_acceptance.sql. Without this,
-- criterion 3 compared 'mesure' with its own label and always failed.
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
        RAISE EXCEPTION 'B3-S2 : % critere(s) en echec : %', failed, names
            USING HINT = 'Le tableau ci-dessus donne attendu et constate pour chacun.';
    END IF;
END $$;
