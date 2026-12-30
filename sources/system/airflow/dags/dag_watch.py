"""B32-L3: the watch over the ingestion, every five minutes.

Block: B3.
Lot: B32-L3.
Competency: B32-C3, B32-C4.
Covers: B32-EC4-03, B32-EC4-06, B32-EC3-03, B32-EC4-02.

Why a DAG of its own. The four controls of diagram 3.3 -- freshness, empty
runs, rejection rate, volume invariant -- ran from B3-N9 to B32-L3 as the last
two tasks of dag_ingest. A control inside the DAG it watches cannot say that
this DAG has stopped: a paused dag_ingest, a poll failing every minute, a run
killed by its timeout -- in each case the control tasks never run, and the
freshness alert that exists for exactly that case is never sent. Out here, the
controls run whatever dag_ingest does, and its silence becomes a message.

What did not move. health.check and health.notify_ops are unchanged: the same
facts, the same limits, the same transitions, the same channel. The producer's
signals (a stretch lost to a 422, the end of the replay) stay in the poll of
dag_ingest, because they are read from the producer's answer, which only the
poll sees (health.notify_stream).

Every five minutes, and no more often: the freshness limit is ten minutes, so
an outage is announced 10 to 15 minutes after the last success. A run every
minute would announce it at most four minutes sooner, for five times the runs.
Messages are sent on TRANSITION, so the cadence does not change their number.

The dag_id of a message is the DAG watched, dag_ingest (health.WATCHED_DAG);
its run_id is the run of THIS DAG that saw the change. The two are what an
operator needs: what is concerned, and when it was seen.

Activated with the ingestion, by fd-manager.ps1 realtime -Start, and paused
with it by -Stop. Active over an empty journal it would announce, rightly, that
the pipeline never succeeded.
"""
from __future__ import annotations

import datetime as dt
import logging

import pendulum
from airflow.decorators import dag, task

__all__ = ["watch_ingestion"]

log = logging.getLogger(__name__)

# --- local constants ---------------------------------------------------------

_DAG_ID = "dag_watch"


@dag(
    dag_id=_DAG_ID,
    description="B32-L3: the four controls of diagram 3.3 over dag_ingest",
    schedule="*/5 * * * *",
    start_date=pendulum.datetime(2026, 12, 10, tz="Europe/Paris"),
    catchup=False,                  # a past state cannot be watched again
    max_active_runs=1,
    # Two queries and at most a few posts: seconds. Past two minutes something
    # is stuck, and the next run is three minutes away.
    dagrun_timeout=dt.timedelta(minutes=2),
    tags=["B32-L3", "B3-N9", "BC03", "B32-C3", "B32-C4"],
    default_args={"retries": 1, "retry_delay": dt.timedelta(seconds=30)},
)
def watch_ingestion():

    @task
    def check() -> dict:
        """The four controls of diagram 3.3 over dag_ingest's journal.

        It raises on nothing a control found. A red control is this task's
        normal output, not an error. It does fail on its own infrastructure
        -- an unreachable database -- because that is a red task and not a
        verdict.

        Lot: B3-N9, B32-L3.
        Competency: B32-C4.
        Covers: B32-EC4-03.
        """
        from airflow.operators.python import get_current_context

        from fraud import config, db, health

        run_id = str(get_current_context()["run_id"])
        settings = config.load()
        with db.connect("fd_ingest") as conn:
            report = health.check(conn, settings, health.WATCHED_DAG, run_id,
                                  run_dag_id=_DAG_ID)

        log.info("controles : %s", health.render(report))
        return report

    @task
    def raise_and_notify_ops(report: dict) -> dict:
        """Tell the pipeline owner what CHANGED, and record that it went out.

        On transition, never on condition: fd_ops_state holds the last state
        and health.notify_ops sends only a change -- the return to green
        included.

        A send that fails raises here, deliberately. The state is not recorded,
        so the next run sees the same transition and tries again; and the red
        task is the only thing left that can tell anybody the channel for
        telling anybody is broken.

        Lot: B3-N9, B32-L3.
        Competency: B32-C3, B32-C4.
        Covers: B32-EC4-03, B32-EC4-06.
        """
        from fraud import config, db, health

        settings = config.load()
        with db.connect("fd_ingest") as conn:
            sent = health.notify_ops(conn, settings, report)

        if sent["failed"]:
            raise AssertionError(
                "canal d'exploitation %r : %d transition(s) non transmise(s). "
                "L'etat n'est PAS enregistre, donc la prochaine execution "
                "reessaiera ; cette tache rouge est le seul avertissement "
                "restant quand le canal d'avertissement est casse."
                % (sent["channel"], sent["failed"]))
        if sent["sent"]:
            log.warning("exploitation : %d message(s) envoye(s) sur %s",
                        sent["sent"], sent["channel"])
        return sent

    @task
    def signal_alive(sent: dict) -> bool:
        """Ping the external dead man's switch: the watcher ran to the end.

        Who watches the watcher (B32-L3, 18 December 2026). If the instance
        stops, or the scheduler falls, no control runs and nothing leaves; the
        external service notices the silence and writes to the operator by
        e-mail. Last of the chain: a run that could not notify does not ping,
        so a broken operations channel is caught too. No URL, no ping.

        Lot: B32-L3.
        Competency: B32-C4.
        Covers: B32-EC4-03.
        """
        from fraud import config, health

        pinged = health.heartbeat(config.load())
        if not pinged:
            log.info("signal de vie : OPS_HEARTBEAT_URL vide, aucun envoi")
        return pinged

    signal_alive(raise_and_notify_ops(check()))


watch_ingestion()
