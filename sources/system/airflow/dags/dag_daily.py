"""B3-S4 / B3-P4: the morning report, one run a day.

Block: B3.
Lot: B3-P4.
Competency: B32-C1, B32-C3, B32-C4.
Covers: B32-EE1-02, B32-EE0-01, B32-EI2-03, B32-EI1-01, B32-EC3-02, B32-EC4-03.

The only DAG of this project where catchup=True: it
follows from the two axes of time. A missing morning must be
catchable, and a catch-up has to produce the document of the day it covers with
the knowledge of that day -- not that day seen with today's knowledge. Nothing
else here can be caught up: the stream returns the transaction of the instant,
so a backfill of dag_ingest would replay a past it cannot collect, and a
backfill of dag_train would retrain on data that has moved.

The cadence is not the window, and confusing the two is the defect this
docstring exists to prevent. Airflow's interval for "0 6 * * *" runs from 06:00
to 06:00:

    the run that FIRES on 17 November at 06:00 carries
        data_interval_start = 16 November 06:00
        data_interval_end   = 17 November 06:00

A report built on that interval would cover from six in the morning to six in
the morning, which is not a day an analyst recognises and would split every
night's fraud peak -- measured at 84 of every 100 frauds between 22h and 03h --
across two documents. So the covered day is derived: it is the calendar day of
data_interval_start, read in the declared zone, and the window is that day from
midnight to midnight. The run above therefore covers 16 November entirely.

The derivation is deterministic, so the property that matters survives: a
catch-up of 3 November computes exactly the window the original run computed,
and fraud/report.py carries no production timestamp, so the document is
identical to the byte.

The knowledge date is data_interval_end, never the clock. It is the instant the
run is for -- 06:00 the morning after -- so a catch-up months later still asks
"what was known at six on the 4th of November", and section 3 shows the verdicts
that had fallen by then and no others.

Two roles, and the journal is not the report's. The report runs under fd_report,
which has no access to the raw zone and may write only its own journal
(fd_reports). The pipeline journal, fd_pipeline_runs, is the pipeline's and is
written under fd_ingest. Hence three tasks rather than one: an operator who
reads a red task must see which of the two failed.

A report waits for its day to be delivered whole (B32-L4). On 15 December 2026
the stack restarted after a night off: the catch-up produced the report of the
14th at once, before the stream had caught up the end of that day, and the
document counted 3,160 payments of a day that held 3,885. wait_for_ingestion
now holds the run until a transaction later than the end of the covered day is
stored -- every five minutes, in reschedule mode so a worker slot is not held,
for six hours at most; past that the run fails and the morning is visibly
missing rather than silently wrong. At 06:00 in steady state the condition
holds already: the wait costs one query.

No counts in fd_pipeline_runs for this DAG, deliberately. "Lines read, valid,
rejected" has no meaning for a report, and n_read = n_payments would be a figure
invented to fill a column. What the report covered is in fd_reports, which was
built for it.
"""
from __future__ import annotations

import datetime as dt
import logging
import zoneinfo

import pendulum
from airflow.decorators import dag, task

__all__ = ["daily"]

log = logging.getLogger(__name__)

# --- local constants ---------------------------------------------------------

_DAG_ID = "dag_daily"


def _mark_failed(context) -> None:
    """Close the run as FAILED. A callback must never raise.

    The convention of this repository since B3-N9: a callback on the DAG and not a
    task carrying trigger_rule="one_failed", because dagrun_timeout fails the
    run and a task could then never be scheduled. runs.abandon() marks only what
    is still running, so a failure after close_run cannot overwrite a recorded
    success.

    Lot: B3-P4.
    Competency: B32-C4.
    Covers: B32-EC4-03.
    """
    run_id = str(context.get("run_id", "?"))
    try:
        from fraud import db, runs
        with db.connect("fd_ingest") as conn:
            closed = runs.abandon(conn, run_id, dag_id=_DAG_ID)
            conn.commit()
        if closed:
            log.error("execution %s marquee en echec", run_id)
    except Exception:                       # noqa: BLE001 -- best effort only
        log.exception("could not mark run %s as failed", run_id)


def _declared_schedule() -> str:
    """The cadence in the report mode in force (governance.yml, report.mode):
    "0 6 * * *" nominal, "0 14 * * *" demo. Read, not written here, so that a
    switch of mode moves the delivery hour and the covered day together.

    Read at parse time, governance only: no connection variable is needed to
    parse a DAG.
    """
    from fraud import config
    return config.declared_report_schedule()


@dag(
    dag_id=_DAG_ID,
    description="B3-S4/B3-P4: the morning report of the previous calendar day",
    schedule=_declared_schedule(),
    start_date=pendulum.datetime(2026, 11, 16, tz="Europe/Paris"),
    # The only true here. See the module docstring: a missing morning must be
    # catchable, and a catch-up produces the document of its day with the
    # knowledge of its day.
    catchup=True,
    # One at a time, so a catch-up of several days runs in order and two reports
    # never write while the other records.
    max_active_runs=1,
    # The wait for the stream (six hours at most, see wait_for_ingestion) plus
    # the half hour the report itself was given before B32-L4.
    dagrun_timeout=dt.timedelta(hours=6, minutes=30),
    tags=["B3-S4", "B3-P4", "BC03", "B32-C2", "B32-C3", "B32-C4"],
    default_args={"retries": 1, "retry_delay": dt.timedelta(minutes=2)},
    on_failure_callback=_mark_failed,
)
def daily():

    @task.sensor(poke_interval=300, timeout=6 * 3600, mode="reschedule")
    def wait_for_ingestion() -> bool:
        """Hold the run until the stream has delivered the covered day whole.

        The defect of 15 December 2026: see the module docstring. The covered
        day and its window are derived exactly as produce() derives them -- from
        the interval, never from the clock -- and the condition is
        report.ingestion_covers(): a transaction later than the end of the
        window is stored. Under fd_report, which reads the exploited layer.

        Past the timeout the task fails, the run with it, and the callback
        closes the journal: a missing morning is caught by the absence check, a
        wrong one by nobody. Should the source have ended (410) before the end
        of a day, that day's report waits in vain: produce it by hand with
        tools/daily_report.py once the cause is known.

        Lot: B32-L4.
        Competency: B32-C4, B32-C5.
        Covers: B32-EC1-06, B32-EE3-02.
        """
        from airflow.operators.python import get_current_context

        from fraud import config, db, report

        context = get_current_context()
        settings = config.load()
        zone = zoneinfo.ZoneInfo(settings.report_timezone)
        day = context["data_interval_start"].astimezone(zone).date()
        window = report.window_for(settings, day,
                                   knowledge_at=context["data_interval_end"])

        with db.connect("fd_report") as conn:
            covered, latest = report.ingestion_covers(conn, window)
        if not covered:
            log.warning("journee %s pas encore livree en entier : derniere "
                        "transaction stockee au %s, fin de journee au %s ; "
                        "nouvel essai dans 5 minutes",
                        window.day, latest, window.end)
        return covered

    @task
    def open_run() -> dict:
        """Open the pipeline journal. Under fd_ingest: the journal is the
        pipeline's, not the report's.

        Lot: B3-P4.
        Competency: B32-C4.
        Covers: B32-EC4-03.
        """
        from airflow.operators.python import get_current_context

        from fraud import db, runs

        run_id = str(get_current_context()["run_id"])
        with db.connect("fd_ingest") as conn:
            runs.start(conn, run_id, _DAG_ID)
            conn.commit()
        return {"run_id": run_id}

    @task
    def produce(opened: dict) -> dict:
        """Gather, render, write the document and record it in fd_reports.

        The window is derived from the interval and never from the clock, which
        is what makes a catch-up produce the document of its own day. See the
        module docstring for why the covered day is not the interval.

        Lot: B3-P4.
        Competency: B32-C2, B32-C3.
        Covers: B32-EE1-02, B32-EE0-01, B32-EI2-03.
        """
        from airflow.operators.python import get_current_context

        from fraud import config, db, report

        context = get_current_context()
        settings = config.load()
        zone = zoneinfo.ZoneInfo(settings.report_timezone)

        # The calendar day of the interval's START, read in the declared zone.
        # Its window is report.window_for()'s -- the one definition the
        # dashboard and the checker read as well. In demo mode the interval
        # starts at 14:00 and the day at noon: the date is the same, and the
        # window runs from that noon to the next.
        day = context["data_interval_start"].astimezone(zone).date()
        window = report.window_for(settings, day,
                                   knowledge_at=context["data_interval_end"])

        log.info("journee couverte %s, connaissance au %s",
                 window.day, window.knowledge_at)

        with db.connect("fd_report") as conn:
            recorded = report.produce(conn, settings, window)

        # XCom carries JSON, so a date, a datetime and a Decimal cannot travel.
        # The defect of 16 November 2026, eleven frames deep in another DAG:
        # converted here, at the boundary, rather than discovered there.
        return {"report_date": recorded["report_date"].isoformat(),
                "knowledge_date": recorded["knowledge_date"].isoformat(),
                "path": recorded["path"],
                "content_digest": recorded["content_digest"],
                "n_payments": int(recorded["n_payments"]),
                "n_alerts": int(recorded["n_alerts"]),
                "n_verdicts": int(recorded["n_verdicts"]),
                "n_pending": int(recorded["n_pending"]),
                "model_version": recorded["model_version"],
                "threshold": (float(recorded["threshold"])
                              if recorded["threshold"] is not None else None)}

    @task
    def close_run(opened: dict, produced: dict) -> dict:
        """Close the journal as a success. No counts: see the module docstring.

        Lot: B3-P4.
        Competency: B32-C4.
        Covers: B32-EC4-03.
        """
        from fraud import db, runs

        with db.connect("fd_ingest") as conn:
            runs.finish(conn, opened["run_id"], runs.SUCCESS, dag_id=_DAG_ID)
            conn.commit()
        log.info("rapport du %s : %d paiement(s), %d alerte(s), %d verdict(s), "
                 "%d en attente -> %s",
                 produced["report_date"], produced["n_payments"],
                 produced["n_alerts"], produced["n_verdicts"],
                 produced["n_pending"], produced["path"])
        return produced

    # The wait comes before the journal is opened: a run that waits has
    # produced nothing yet, and a "running" row held for hours would read as a
    # stalled execution to whoever lists them.
    waited = wait_for_ingestion()
    opened = open_run()
    waited >> opened
    close_run(opened, produce(opened))


daily()
