-- The RECORDED paths become relative to their root (B32-L5K).
-- Block: B32.
-- Lot: B32-L5K.
-- Competency: B32-C2, B32-C4.
-- Covers: B32-EC5-04, B32-EI2-05.
--
-- WHY. Since B32-L5K the datasets and the morning reports live in a bucket,
-- each container's runtime/ being a cache of it (fraud/storage.py). A path
-- relative to its root -- fraud_scoring/<version>/train.parquet, 2026-12-14.md
-- -- names the same file on any disk and in the bucket; an absolute one names a
-- place in ONE container. New rows are written relative (datasets.register,
-- report.recorded_path); this rewrites the rows written before.
--
-- A PREFIX STRIP AND NOTHING MORE, like 050: only the paths under the declared
-- roots are touched, in their absolute form (/opt/project/runtime/...) and in
-- their form relative to the project (runtime/...). Idempotent: a path already
-- relative to its root matches nothing. The readers accept both forms anyway
-- (fraud.storage.Store.resolve), so the order of the deployment does not matter.
--
-- Applied by `.\fd-manager.ps1 init`, after 050.

DO $$
DECLARE
    reports_rows  integer;
    datasets_rows integer;
BEGIN
    UPDATE fd_reports
       SET path = CASE
                    WHEN path LIKE '/opt/project/runtime/reports/%'
                      THEN right(path, -length('/opt/project/runtime/reports/'))
                    ELSE right(path, -length('runtime/reports/'))
                  END
     WHERE path LIKE '/opt/project/runtime/reports/%'
        OR path LIKE 'runtime/reports/%';
    GET DIAGNOSTICS reports_rows = ROW_COUNT;

    UPDATE fd_datasets
       SET train_path = CASE
                          WHEN train_path LIKE '/opt/project/runtime/datasets/%'
                            THEN right(train_path, -length('/opt/project/runtime/datasets/'))
                          WHEN train_path LIKE 'runtime/datasets/%'
                            THEN right(train_path, -length('runtime/datasets/'))
                          ELSE train_path
                        END,
           test_path  = CASE
                          WHEN test_path LIKE '/opt/project/runtime/datasets/%'
                            THEN right(test_path, -length('/opt/project/runtime/datasets/'))
                          WHEN test_path LIKE 'runtime/datasets/%'
                            THEN right(test_path, -length('runtime/datasets/'))
                          ELSE test_path
                        END
     WHERE train_path LIKE '/opt/project/runtime/datasets/%'
        OR train_path LIKE 'runtime/datasets/%'
        OR test_path  LIKE '/opt/project/runtime/datasets/%'
        OR test_path  LIKE 'runtime/datasets/%';
    GET DIAGNOSTICS datasets_rows = ROW_COUNT;

    RAISE NOTICE 'chemins rendus relatifs a leur racine : % rapport(s), % dataset(s)',
                 reports_rows, datasets_rows;
END $$;
