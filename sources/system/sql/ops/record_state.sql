-- Record a control's new state, AFTER the message went out.
-- Block: B3.
-- Lot: B3-N9.
-- Competency: B32-C4.
-- Covers: B32-EC4-03.
--
-- One row per control and not one per transition: this is a state, not a
-- journal. The history of the messages is fd_ops_notifications (B3-S6/B3-R9), one
-- row per message SENT -- a few per incident, not 1,440 a day -- written in the
-- same transaction (sql/ops/journal_notification.sql).
INSERT INTO fd_ops_state (control, state, since, detail, dag_id, run_id,
                          notified_at)
VALUES (%(control)s, %(state)s, now(), %(detail)s, %(dag_id)s, %(run_id)s,
        now())
ON CONFLICT (control) DO UPDATE
   SET state       = excluded.state,
       since       = excluded.since,
       detail      = excluded.detail,
       dag_id      = excluded.dag_id,
       run_id      = excluded.run_id,
       notified_at = excluded.notified_at;
