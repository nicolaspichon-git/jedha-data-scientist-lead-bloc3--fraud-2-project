-- Journal one message of the operations channel, AFTER it was sent.
-- Block: B3.
-- Lot: B3-R9 (B3-S6).
-- Competency: B32-C4.
-- Covers: B32-EC4-03, B32-EC4-06.
--
-- Run in the transaction that records fd_ops_state (fraud/health.py,
-- notify_ops): the state and its journal commit together or not at all.
-- The casts are not decoration: psycopg sends untyped parameters, and an
-- untyped one is text -- which a jsonb or integer column refuses.
INSERT INTO fd_ops_notifications
       (control, state, detail, channel, dag_id, run_id, watched_dag,
        window_minutes, facts)
VALUES (%(control)s, %(state)s, %(detail)s, %(channel)s, %(dag_id)s,
        %(run_id)s, %(watched_dag)s, %(window_minutes)s::integer,
        %(facts)s::jsonb);
