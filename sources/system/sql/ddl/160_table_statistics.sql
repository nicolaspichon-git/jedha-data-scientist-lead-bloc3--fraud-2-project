-- PLANNER STATISTICS THAT FOLLOW THE STREAM, table by table.
-- Block: B32.
-- Lot: B32-L4.
-- Competency: B32-C4, B32-C5.
-- Covers: B32-EC1-06.
--
-- THE DEFECT OF 15 DECEMBER 2026, and the point aia-ml4fd had left open (its
-- L5, 21 November). PostgreSQL re-analyses a table once about 10 % of its rows
-- have changed (autovacuum_analyze_scale_factor = 0.1). Here the four tables
-- below start at 1.3 million historical rows, so the threshold is some 130,000
-- rows -- more than a month of stream at 4,000 transactions a day.
--
-- Meanwhile the statistics taken after the historical load (10 December)
-- described a table with ONE batch and no stream row. Measured on the 15th,
-- five days into the stream: the planner estimated 1 stream row in
-- fd_raw_events (5,380 real, 637 batches) and believed every batch_id matched
-- all of fd_transactions -- so it read the whole batch index 637 times,
-- discarding 829 million rows to keep 5,380. s3_acceptance.sql took 4 min 56 s,
-- and longer every day; after a manual ANALYZE, 4.5 s.
--
-- An ABSOLUTE threshold therefore, not a share: re-analysed every 5,000
-- changed rows, about a day and a half of stream. An ANALYZE inside dag_ingest
-- was the other option, rejected: it would add a cost to every minute of the
-- production path, where autovacuum works beside it.
--
-- Applied by `fd-manager init` under the owner of the tables, the only role
-- allowed to set them; replayable, ALTER TABLE ... SET overwrites.
ALTER TABLE fd_raw_events   SET (autovacuum_analyze_scale_factor = 0,
                                 autovacuum_analyze_threshold    = 5000);
ALTER TABLE fd_transactions SET (autovacuum_analyze_scale_factor = 0,
                                 autovacuum_analyze_threshold    = 5000);
ALTER TABLE fd_ground_truth SET (autovacuum_analyze_scale_factor = 0,
                                 autovacuum_analyze_threshold    = 5000);
ALTER TABLE fd_scores       SET (autovacuum_analyze_scale_factor = 0,
                                 autovacuum_analyze_threshold    = 5000);
