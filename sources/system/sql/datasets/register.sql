-- Record a dataset and its base rates.
-- Block: B3.
-- Lot: B3-M0.
-- Competency: B32-C1.
-- Covers: B32-EC5-04.
--
-- Idempotent: the recipe digest is the key, and a recipe already recorded keeps
-- its row. The CHECK constraints of sql/ddl/070_datasets.sql refuse a side
-- without a positive.
INSERT INTO fd_datasets
       (recipe_digest, family, version, cut_off, features, split_rule,
        schema_version, train_path, test_path, n_train, n_test,
        n_train_pos, n_test_pos, base_rate_train, base_rate_test)
VALUES (%(recipe_digest)s, %(family)s, %(version)s, %(cut_off)s, %(features)s,
        %(split_rule)s, %(schema_version)s, %(train_path)s, %(test_path)s,
        %(n_train)s, %(n_test)s, %(n_train_pos)s, %(n_test_pos)s,
        %(base_rate_train)s, %(base_rate_test)s)
ON CONFLICT (recipe_digest) DO NOTHING;
