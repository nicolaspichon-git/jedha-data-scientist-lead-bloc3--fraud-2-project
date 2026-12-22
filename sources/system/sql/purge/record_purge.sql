-- Record what a purge did to one store.
--
-- Block: B3.
-- Lot: B3-Q6.
-- Competency: B32-C4.
-- Covers: B32-EC4-03, B32-EC4-07.
--
-- AFTER THE DELETION, like every other journal of this project and for the
-- same reason turned around: recording first would claim a purge that may not
-- happen, and nothing would ever correct the claim. Recording after can leave
-- rows deleted without a journal line -- which the acceptance of B3-S5 CATCHES,
-- by recomputing the oldest row of each store. One failure is silent, the
-- other is loud.
--
-- Parameters: run_id, as_of, cutoff, before_date, store, n_batches,
--             n_deleted, n_refused, n_resumed, share, batch_id
--             (batch_id null for a retention purge: B3-Q7).

INSERT INTO fd_purges (dag_id, run_id, as_of, cutoff, before_date, store,
                       n_batches, n_deleted, n_refused, n_resumed, share,
                       batch_id)
VALUES (%(dag_id)s, %(run_id)s, %(as_of)s, %(cutoff)s, %(before_date)s, %(store)s,
        %(n_batches)s, %(n_deleted)s, %(n_refused)s, %(n_resumed)s,
        %(share)s, %(batch_id)s);
