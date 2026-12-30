"""B3-S5 / B3-Q5: the purge, once a week, on Sunday.

Block: B3.
Lot: B3-Q5.
Competency: B32-C3, B32-C4.
Covers: B32-EE0-01, B32-EI1-01, B32-EI4-02, B32-EC3-02, B32-EC4-03, B32-EC4-07, B32-EC4-08B, B32-EC3-03.

The only DAG of this project that destroys. Everywhere else a mistake is
repaired by a replay; here it is permanent, and every choice below follows from
that asymmetry rather than from habit.

Weekly and not daily, for the opposite of the usual reason. A purge at ninety
days has no daily urgency -- nothing is gained by removing on Monday what could
go on Sunday -- and a destructive task that runs rarely is a task whose failure
is noticed. A daily purge that breaks on a Tuesday is a line in a log; a weekly
one that breaks is a red run somebody sees.

04:00 on Sunday. The hour depends on the other DAGs: the
purge deletes batches of the raw zone, and dag_ingest_verdicts reads the raw
zone at 02:00 to write the verdicts that have fallen. At the same instant the
purge would take batches out from under it. dag_train holds Monday 03:00 and
dag_daily 06:00, so Sunday at four is the hour where nothing else runs.

No catchup, and that is the opposite of dag_daily. a missed morning report must
be produced for the day it covers, with the knowledge of that day -- so that
DAG catches up. A missed purge needs nothing of the kind: the rows it would
have deleted are still there next Sunday, and the boundary will simply be a
week later. Replaying old purge windows would delete against a stale boundary
for no gain at all.

The boundary is data_interval_end, never the clock. The same discipline as the
morning report, for a sharper reason: a purge whose boundary came from now()
could not be reasoned about after the fact ("what did the run of 22 November
delete?") and could not be replayed in a demonstration either.

And the override of B3-Q2 is not exposed here. fraud.purge.plan() takes a `before`
that moves the boundary for every store at once; it exists so that a purge can
be tried without waiting until February 2027, and it belongs to the command
line. A parameter of a demonstration left in an orchestrator ends up being
used -- which here means deleting data that had not reached its retention.

The guard stops the run before anything goes. check_share is a task of its own
and it fails rather than warning afterwards: beyond the declared share
(purge.max_share) the run is red on Sunday morning and nothing has been
deleted. Confirming such a purge is a human act, and it is done by hand with
`fd-manager purge -Apply -Force`.

One task for the two stores, deliberately against the first design of B3-S5,
which foresaw purge_raw and purge_quarantine side by side. The quarantined rows of a
batch derive from its raw lines and must go first (fraud/purge.py,
PURGE_ORDER): wiring two tasks here would put that order in a second place,
where a later hand could reverse it by dragging an arrow. The log shows one
line per store and per batch, so nothing is lost in readability.

TWO ROLES. The deletion runs under fd_purge, the only role in the project that
may delete, and which cannot read the exploited layer at all
(sql/ddl/120_purge_role.sql). The pipeline journal is the pipeline's and is
written under fd_ingest, as in dag_daily -- fd_purge may not insert into it.
"""
from __future__ import annotations

import datetime as dt
import logging

import pendulum
from airflow.decorators import dag, task

__all__ = ["purge_beyond_retention"]

log = logging.getLogger(__name__)

# --- local constants ---------------------------------------------------------

_DAG_ID = "dag_purge"


def _mark_failed(context) -> None:
    """Close the run as FAILED. A callback must never raise.

    The convention of this repository since B3-N9: a callback on the DAG and not a
    task carrying trigger_rule="one_failed", because dagrun_timeout fails the
    run and such a task could then never be scheduled. runs.abandon() marks
    only what is still running, so a failure after close_run cannot overwrite a
    recorded success.

    Lot: B3-Q5.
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


@dag(
    dag_id=_DAG_ID,
    description="B3-S5/B3-Q5: purge beyond retention, weekly",
    schedule="0 4 * * 0",                   # Sunday 04:00 -- see the docstring
    start_date=pendulum.datetime(2026, 11, 16, tz="Europe/Paris"),
    # Not caught up: a missed purge has nothing to replay, and an old boundary
    # would delete against a week that no longer means anything.
    catchup=False,
    # Two purges at once would fight over the same batches, and the loser would
    # read a digest the winner had just made obsolete.
    max_active_runs=1,
    dagrun_timeout=dt.timedelta(hours=2),
    tags=["B3-S5", "B3-Q5", "BC03", "B32-C2", "B32-C3", "B32-C4"],
    # NO RETRY. The work is idempotent and resumable -- a batch half deleted
    # carries its mark and the next run finishes it -- so a retry buys nothing
    # that waiting does not, and a destructive job should surface its failure
    # rather than quietly try again.
    default_args={"retries": 0},
    on_failure_callback=_mark_failed,
)
def purge_beyond_retention():

    @task
    def open_run() -> dict:
        """Open the pipeline journal. Under fd_ingest: the journal is the
        pipeline's, and fd_purge may not write to it.

        Lot: B3-Q5.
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
    def dry_run(opened: dict) -> dict:
        """Count what would go, and name what is refused. DELETES NOTHING.

        verify=False here, and that is not a shortcut: recomputing every
        candidate batch's fingerprint costs an md5 over 555 thousand rows and
        some 200 MB for a historical batch, and the executor verifies each
        batch again immediately before deleting it -- which is the check that
        decides. Asking twice would double the cost of the one that does not.

        Lot: B3-Q5.
        Competency: B32-C5.
        Covers: B32-EC0-01, B32-EI2-06.
        """
        from airflow.operators.python import get_current_context

        from fraud import config, db, purge

        context = get_current_context()
        settings = config.load()
        # The BOUNDARY. data_interval_end is the instant this run is for; no
        # `before` is passed, and none can be: see the module docstring.
        as_of = context["data_interval_end"]

        with db.connect(purge.ROLE) as conn:
            report = purge.plan(conn, settings, as_of=as_of)

        log.info("%s", purge.render(report))
        return report

    @task
    def check_share(report: dict) -> dict:
        """Stop the run if the purge would exceed the declared share.

        A task of its own, and it fails. B3-S5 was specified that way from the start,
        rather than purging and warning afterwards: a purge of 90 % of a store
        may be legitimate -- a retention shortened on purpose -- but it is
        never a routine, and what tells the two apart is a human saying so.

        Lot: B3-Q5.
        Competency: B32-C4.
        Covers: B32-EC0-01, B32-EC3-02.
        """
        from fraud import purge

        try:
            purge.assert_allowed(report)
        except purge.PurgeRefused as refused:
            log.error("%s", refused)
            log.error("Pour la confirmer en connaissance de cause : "
                      ".\\fd-manager.ps1 purge -Apply -Force")
            raise
        log.info("part declaree respectee : %d ligne(s) a supprimer sur "
                 "%d lot(s)", report["rows"], report["batches"])
        return report

    @task
    def delete(opened: dict, report: dict) -> dict:
        """Delete. Rows leave the database here.

        confirm=False, so fraud.purge.execute() applies the guard a second
        time: check_share above is the readable gate, this is the one that
        cannot be removed by rewiring the DAG.

        The run_id travels from open_run so that fd_purges names the Airflow
        run that did it. A purge run by hand records a null there, which is a
        fact worth keeping rather than hiding behind an invented identifier.

        Lot: B3-Q5.
        Competency: B32-C2, B32-C3.
        Covers: B32-EE2-01, B32-EI4-02, B32-EC4-07, B32-EC4-08B.
        """
        from airflow.operators.python import get_current_context

        from fraud import config, db, purge

        context = get_current_context()
        settings = config.load()

        with db.connect(purge.ROLE) as conn:
            summary = purge.execute(conn, settings, report,
                                    context["data_interval_end"],
                                    run_id=opened["run_id"], dag_id=_DAG_ID)

        log.info("%s", purge.render_execution(summary))
        return summary

    @task
    def close_run(opened: dict, summary: dict) -> dict:
        """Close the journal as a success.

        No counts in fd_pipeline_runs for this DAG, as for dag_daily: "lines
        read, valid, rejected" has no meaning for a purge, and n_read = rows
        deleted would be a figure invented to fill a column. What was deleted
        is in the purge marks of the batches themselves, and B3-Q6 journals it.

        Lot: B3-Q5.
        Competency: B32-C4.
        Covers: B32-EC4-03.
        """
        from fraud import db, runs

        with db.connect("fd_ingest") as conn:
            runs.finish(conn, opened["run_id"], runs.SUCCESS, dag_id=_DAG_ID)
            conn.commit()
        log.info("purge : %d ligne(s) supprimee(s) en %d lot(s), %d refus",
                 summary["rows"], summary["batches"],
                 len(summary["refused"]))
        return summary

    opened = open_run()
    close_run(opened, delete(opened, check_share(dry_run(opened))))


purge_beyond_retention()
