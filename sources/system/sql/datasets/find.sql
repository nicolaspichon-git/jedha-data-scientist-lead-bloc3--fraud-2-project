-- The dataset a recipe already produced, if any.
-- Block: B3.
-- Lot: B3-M0.
-- Competency: B32-C1, B32-C5.
-- Covers: B32-EC5-04.
--
-- The column names are the keys of the dictionary datasets.find() returns.
SELECT recipe_digest, family, version, cut_off, features, split_rule,
       train_path, test_path, n_train, n_test, n_train_pos, n_test_pos,
       base_rate_train, base_rate_test
FROM   fd_datasets
WHERE  recipe_digest = %(recipe_digest)s;
