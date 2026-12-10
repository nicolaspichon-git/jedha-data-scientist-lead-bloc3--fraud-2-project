"""B3-S3 / B3-N7: the real-time ingestion, one run a minute.

Block: B3.
Lot: B3-N7.
Competency: B32-C1, B32-C2, B32-C3, B32-C4.
Covers: B32-EE1-01, B32-EE3-01, B32-EE1-03, B32-EI2-01, B32-EI2-04, B32-EI1-01, B32-EC3-02, B32-EC4-03, B32-EC5-04, B32-EC5-05.

THE RAW ZONE IS THE HAND-OFF, and that is the design rather than a convenience.
Airflow passes JSON between tasks, not Python objects, so the readings cannot
travel. They do not need to: the poll writes them to fd_raw_events -- durable
and append-only -- and every later task re-reads from there. Two consequences
that matter more than the plumbing:

  THE POLL IS THE ONLY TASK THAT TOUCHES THE NETWORK. It is the one task with
  no retry: a failed call loses nothing (the next run asks again from the same
  since), so retrying inside the run would only spend the minute. Everything
  after it is replayable from the table, and those tasks do retry.

  A FAILURE DOWNSTREAM LOSES NOTHING. The transactions are already in the raw
  zone; a replay types, scores and alerts them.

EIGHT TASKS, AND THE LAST TWO WERE MISSING FOR A WHOLE PROCESS. The first
breakdown of B3-S3 named five; scoring was separated from typing in B3-N7, because a tracking server that is
down must show as a RED TASK and not as a warning line inside a green run. The
last two are B3-N9's, and they are stage (3c) of diagram 3.3 -- the controls and the
operations channel -- which that diagram specified, that first breakdown did not list,
and nobody missed until the diagram was read against the code. See fraud/health.py
for what the traceability table could not see.

THE TWO AUDIENCES ARE TWO TASKS, which is why raise_and_notify_fraud is named for
its reader. It tells the analyst a TRANSACTION was flagged, under a capacity of
60 a day. raise_and_notify_ops tells the pipeline owner that a STATE OF THE CHAIN
changed. Same three-line channel interface, deliberately different destinations:
governance.yml refuses two equal ones, because an analyst who receives pipeline
messages stops reading alerts.

THE CONTRACT, since B32-L1B: the producer of fraud-2 (B32-D1, section 1.1.6).
One run a minute makes ONE call, GET /current-transactions?since=<ms>, and
receives every transaction due since the last one stored -- 0, 1 or more,
about 2,730 a day. The resume point is read from the raw zone at each run
(stream.resume_since), so a run that failed, a paused DAG or a restart costs
delay and never transactions, within the producer's window of one day. Past
it, the producer answers 422: the poll resumes at the edge of the window and
the operator is told which stretch was lost (health.notify_stream). The
cadence therefore sets the detection delay -- a minute -- and no longer the
share of the stream that is seen, which is what it set under the former API
of five calls a minute, one transaction a call (B3-N0, B3-N7).

max_active_runs is 1: two collectors running side by side would read the same
resume point and write the same transactions twice.

XCOM CARRIES JSON, SO batch_id TRAVELS AS A STRING and every task that
receives it converts back with uuid.UUID() before handing it to a function.
dag_load_history has done this at the top of three tasks since B3-L2; I had read
that and not applied it, and raw.read_batch failed on
"'str' object has no attribute 'hex'" -- deep inside, naming nothing. It now
refuses a non-UUID with a message that names the fix.

A FAILURE IS CLOSED BY A CALLBACK ON THE DAG and not by a task carrying
trigger_rule="one_failed", which is what B3-N7 first wrote. That rule needs an
upstream task in the failed state AND the scheduler to place one more task; the
dagrun_timeout below fails the RUN and kills what is running, so the marking
task could be skipped in exactly the case the two-minute timeout exists to
catch, leaving the row in 'running' -- the hole the marking exists to close.
dag_load_history has used the callback since B3-L2; this DAG had invented a second
convention for the same job. See _mark_failed.

NO VERDICT IS WRITTEN HERE. That is B3-N6's fourth guarantee: the write lives in
dag_ingest_verdicts, daily, sharing no task with the scoring. tests/test_leak.py
reads these imports to check it.
"""
from __future__ import annotations

import datetime as dt
import logging
import os

import pendulum
from airflow.decorators import dag, task

log = logging.getLogger(__name__)

DAG_ID = "dag_ingest"


def _mark_failed(context) -> None:
    """Close the run as FAILED. A CALLBACK MUST NEVER RAISE.

    WITHOUT THIS THE GUARD OF B3-M1 COUNTS WRONG. It reads fd_pipeline_runs and
    counts state = 'success' and state = 'failed'; a run abandoned in 'running'
    is in neither, so a window of 1,440 runs a day could be full of silent
    failures and still look like a window with no failure at all.

    Why a callback and not a task: see the module docstring. Why the run_id is
    the right key: the poll records the run under str(context["run_id"]), the
    same value Airflow hands this callback.

    AND WHY runs.abandon() AND NOT runs.finish(). B3-N9 hung two control tasks
    after close_run, which records the success. One of them failing would make
    this callback overwrite that success with a failure, and the journal would
    report a failed ingestion while the transactions sit in the table -- which
    B3-M1's guard would then read as a reason to refuse training. abandon() closes
    only what is still RUNNING, i.e. what nobody closed.

    Lot: B3-N9.
    Competency: B32-C4.
    Covers: B32-EC4-03.
    """
    run_id = str(context.get("run_id", "?"))
    try:
        from fraud import db, runs
        with db.connect("fd_ingest") as conn:
            closed = runs.abandon(conn, run_id)
            conn.commit()
        if closed:
            log.error("execution %s marquee en echec", run_id)
    except Exception:                       # noqa: BLE001 -- best effort only
        log.exception("could not mark run %s as failed", run_id)


@dag(
    dag_id=DAG_ID,
    description="B3-S3/B3-N7: real-time ingestion, scoring and alerting",
    schedule="* * * * *",
    start_date=pendulum.datetime(2026, 11, 16, tz="Europe/Paris"),
    catchup=False,                      # 1,440 runs a day: never backfill
    max_active_runs=1,
    # A few seconds nominally (two transactions a minute); a catch-up is cut
    # into runs of realtime.max_rows_per_run rows so that it fits too. Past two
    # minutes something is wrong and a queue of minute-runs would build behind it.
    dagrun_timeout=dt.timedelta(minutes=2),
    tags=["B3-S3", "B3-N7", "BC03", "B32-C2", "B32-C3", "B32-C4"],
    default_args={"retries": 1, "retry_delay": dt.timedelta(seconds=10)},
    # On the DAG and not on a task: dagrun_timeout fails the run, and a
    # one_failed task may never be scheduled then.
    on_failure_callback=_mark_failed,
)
def ingest_realtime():

    @task(retries=0)                    # the network task is never retried
    def poll() -> dict:
        """Ask the producer for what is due since the last transaction stored.

        ONE CALL A RUN (B32-L1B). The since is read from the raw zone, which
        holds what was received and nothing else, so this task keeps no state:
        a rerun computes the same since and asks the same question.

        NO RETRY, and none is needed. A call that failed stored nothing, so
        the next run asks again from the same since and receives what this one
        missed. The run still FAILS on a failed call, so the journal and the
        controls see a minute lost.

        AN EMPTY ANSWER IS A SUCCESS: nothing was due. The run goes on with an
        empty batch and closes with n_read = 0.

        THE PRODUCER'S SIGNALS go out here, before anything can fail: a stretch
        lost to a 422, the end of the replay (410), and the return to normal.
        See health.notify_stream for why they are not one of the controls.

        Lot: B3-N7, B32-L1B.
        Competency: B32-C2, B32-C4.
        Covers: B32-EE1-01, B32-EE3-01, B32-EI2-01, B32-EC4-03, B32-EC5-04,
        B32-EI4-01.
        """
        from airflow.operators.python import get_current_context

        from fraud import config, db, health, raw, runs, stream

        context = get_current_context()
        run_id = str(context["run_id"])
        settings = config.load()
        batch_id = raw.batch_id_for(run_id)

        with db.connect("fd_ingest") as conn:
            since = stream.resume_since(conn, settings.stream_start,
                                        settings.clock_tolerance_s)
            conn.commit()

        # budget_s: the fetch stays inside the dagrun_timeout, so a silent
        # producer ends in a recorded failure and not in a SIGTERM (18 Nov 2026).
        # A CATCH-UP IS CUT INTO RUNS: the producer serves at most
        # max_rows_per_run rows (limit), and the next run's since asks for the
        # rest. first_rows applies the same cap again, in case it did not.
        fetch = stream.fetch_since(
            settings.api_endpoint, since, settings.resume_window_s,
            settings.max_rows_per_run,
            timeout=settings.api_timeout_s, budget_s=settings.poll_budget_s,
            token=settings.producer_auth_token)
        kept = stream.first_rows(fetch.readings, settings.max_rows_per_run)
        if len(kept) < len(fetch.readings):
            log.warning("rattrapage : %d transaction(s) gardee(s) sur %d, la "
                        "suite a la prochaine execution", len(kept),
                        len(fetch.readings))

        with db.connect("fd_ingest") as conn:
            runs.start(conn, run_id, DAG_ID)
            runs.set_batch(conn, run_id, batch_id)
            n_read = stream.write_batch(conn, batch_id, kept) if kept else 0
            if n_read:
                # B3-S5/B3-Q1: the fingerprint is taken where the raw zone is written,
                # in the same transaction, so what was written and what was
                # fingerprinted commit together. A purge refuses a batch
                # without one.
                runs.record_batch_digest(conn, run_id, batch_id)
            conn.commit()
            # AFTER the commit: the rows are safe whatever the channel does.
            signalled = health.notify_stream(conn, settings, DAG_ID, run_id,
                                             fetch)

        if fetch.exhausted:
            raise AssertionError(
                "le producteur a termine son rejeu (410) : plus rien a lire. "
                "Relancer le producteur sur un nouveau T0, ou le regler en "
                "PRODUCER_ON_EXHAUSTED=restart.")
        if not fetch.ok:
            raise AssertionError(
                "appel since=%d en echec : %s. Rien n'est perdu : la prochaine "
                "execution repart du meme since." % (fetch.since_ms,
                                                    fetch.error))
        if signalled["failed"]:
            raise AssertionError(
                "canal d'exploitation %r : le signal du producteur n'a pas pu "
                "etre transmis (%s). Les transactions sont enregistrees."
                % (signalled["channel"], fetch.gap or "etat du flux"))

        log.info("lot %s : %d transaction(s) depuis %d%s", batch_id, n_read,
                 fetch.since_ms, "" if fetch.gap is None else
                 " -- trou %d..%d signale" % fetch.gap)
        # NOTHING READ IS NOT AN ERROR: n_read = 0 closes the run as an empty
        # success, which the empty_run control does not count.
        return {"run_id": run_id, "batch_id": str(batch_id),
                "n_read": n_read, "since_ms": fetch.since_ms}

    @task
    def validate(polled: dict) -> dict:
        """Validate the batch and write the quarantine.

        Lot: B3-N7.
        Competency: B32-C2, B32-C5.
        Covers: B32-EE3-01, B32-EC4-03, B32-EC5-06.
        """
        import uuid as _uuid

        from fraud import config, db, quarantine, raw, stream

        settings = config.load()
        # XCom carries JSON: the identifier arrived as a string.
        batch_id = _uuid.UUID(polled["batch_id"])

        with db.connect("fd_ingest") as conn:
            # The ENVELOPES, not the rows: the clock bound needs our_ms and
            # latency_ms, which the envelope carries. Calling
            # checks.validate_batch on the rows alone was the first draft, and
            # it silently dropped CLOCK_IMPLAUSIBLE from the DAG while the
            # manual runner kept it -- the rule B3-N0 earned by measuring one
            # reading 818 s out, our own process suspended.
            reader = raw.read_batch(conn, batch_id)
            try:
                envelopes = list(reader)
            finally:
                reader.close()
            accepted, items = stream.validate_raw(
                envelopes, settings.max_amount, settings.clock_tolerance_s)
            rejected_lines, reason_rows = quarantine.write(conn, batch_id,
                                                           items)
            conn.commit()

        n_read = polled["n_read"]
        log.info("lu %d, valide %d, rejete %d (%d motif(s))",
                 n_read, n_read - rejected_lines, rejected_lines, reason_rows)
        return {"n_read": n_read, "n_valid": n_read - rejected_lines,
                "n_rejected": rejected_lines, "reason_rows": reason_rows}

    @task
    def type_and_feature(polled: dict, counts: dict) -> int:
        """Type, pseudonymise, and compute the features of the batch.

        Lot: B3-N7.
        Competency: B32-C2.
        Covers: B32-EI2-02, B32-EE2-02, B32-EC4-06.
        """
        import uuid as _uuid

        from fraud import (checks, config, db, features, quarantine, stream,
                           transform)

        settings = config.load()
        batch_id = _uuid.UUID(polled["batch_id"])

        with db.connect("fd_ingest") as conn:
            records = stream.records_from_raw(conn, batch_id)
            # The quarantined lines, read back from the table rather than
            # carried across the task boundary: the one durable record of what
            # was rejected. Passed as `skip`, which is load_transactions' own
            # contract -- filtering the list here would be a second
            # implementation of the same exclusion.
            skip = quarantine.rejected_lines(conn, batch_id)
            n_typed = transform.load_transactions(
                conn, batch_id, records, settings.pepper, skip,
                profile=checks.STREAM_PROFILE)
            n_features = features.apply_batch(conn, batch_id)
            conn.commit()

        log.info("%d transaction(s), %d features", n_typed, n_features)
        return n_typed

    @task
    def score_batch(polled: dict, n_typed: int) -> dict:
        """Score the batch with the registered model version.

        A RED TASK IF THE REGISTRY IS UNREACHABLE, and that is the point of
        separating it: the transactions are already stored, so nothing is lost,
        but the operator must see which stage stopped rather than read a warning
        inside a green run.

        Lot: B3-N7.
        Competency: B32-C3.
        Covers: B32-EE1-03, B32-EI2-03, B32-EC5-05.
        """
        import uuid as _uuid

        from fraud import config, db, score

        settings = config.load()
        batch_id = _uuid.UUID(polled["batch_id"])

        with db.connect("fd_ingest") as conn:
            scorer = score.load(
                settings, tracking_uri=os.environ.get("MLFLOW_TRACKING_URI"))
            frame = score.rows_to_score(conn, batch_id)
            if not len(frame):
                log.info("aucune ligne a scorer dans ce lot")
                conn.commit()
                return {"scored": 0, "flagged": 0,
                        "model_version": scorer.model_version}
            rows = score.as_rows(frame, scorer.scores(frame), scorer)
            written = score.write(conn, rows)
            conn.commit()

        flagged = sum(1 for row in rows if row["flagged"])
        log.info("score %d transaction(s) avec la version %s, seuil %.2f : "
                 "%d au-dessus", written, scorer.model_version,
                 scorer.threshold, flagged)
        return {"scored": written, "flagged": flagged,
                "model_version": scorer.model_version}

    @task
    def raise_and_notify_fraud(scored: dict) -> dict:
        """Raise the alerts and notify THE ANALYST, within the declared capacity.

        Named for its reader since B3-N9, which added the second audience: this
        task notifies a flagged TRANSACTION and raise_and_notify_ops notifies a
        state of the CHAIN. The queue this one feeds is the one the capacity of
        60 a day exists to protect.

        Lot: B3-N7.
        Competency: B32-C3, B32-C4.
        Covers: B32-EI2-04, B32-EC3-02, B32-EC4-03.
        """
        from fraud import config, db, notify

        settings = config.load()
        with db.connect("fd_ingest") as conn:
            raised = notify.raise_alerts(conn)
            conn.commit()
            report = notify.notify(conn, settings)

        log.info("notification : %s", notify.render(report))
        return {"raised": raised, "sent": report["sent"],
                "withheld": report["withheld"], "failed": report["failed"]}

    @task
    def close_run(polled: dict, counts: dict, alerted: dict) -> dict:
        """Record the volumes and close the run as a success.

        Fed to fd_pipeline_runs exactly as B3-S1 does, so B3-M1's guard watches this
        process too -- a window whose runs all failed must refuse to train.

        Lot: B3-N7.
        Competency: B32-C4.
        Covers: B32-EC4-03, B32-EC5-04.
        """
        from fraud import db, runs

        with db.connect("fd_ingest") as conn:
            runs.record_counts(conn, polled["run_id"], counts["n_read"],
                               counts["n_valid"], counts["n_rejected"])
            runs.finish(conn, polled["run_id"], runs.SUCCESS)
            conn.commit()
        return {"run_id": polled["run_id"], "alerts": alerted["raised"]}

    @task
    def check(closed: dict) -> dict:
        """The four controls of diagram 3.3, read AFTER the run was closed.

        AFTER, AND THAT IS NOT A PREFERENCE. The controls read
        fd_pipeline_runs, and the counters and the final state are written by
        close_run. Placed before it, this task would read its own run as still
        'running' with a null n_read and report an empty run every minute --
        a control that fires on its own execution.

        IT RAISES ON NOTHING A CONTROL FOUND. A red control is this task's
        normal output, not an error: failing the run on one would stop the
        ingestion the control exists to watch. It does fail on its own
        infrastructure -- an unreachable database -- because that is a red task
        and not a verdict.

        Lot: B3-N9.
        Competency: B32-C4.
        Covers: B32-EC4-03.
        """
        from fraud import config, db, health

        settings = config.load()
        with db.connect("fd_ingest") as conn:
            report = health.check(conn, settings, DAG_ID, closed["run_id"])

        log.info("controles : %s", health.render(report))
        return report

    @task
    def raise_and_notify_ops(report: dict) -> dict:
        """Tell the pipeline owner what CHANGED, and record that it went out.

        ON TRANSITION, NEVER ON CONDITION: 1,440 runs a day would send 1,440
        identical messages while a control stayed red. fd_ops_state holds the
        last state and health.notify_ops sends only a change -- the return to
        green included.

        A SEND THAT FAILS RAISES HERE, deliberately. The state is NOT recorded,
        so the next run sees the same transition and tries again; and the red
        task is the only thing left that can tell anybody the channel for
        telling anybody is broken. The journal keeps its success either way:
        the ingestion did succeed, and runs.abandon() will not take that back.

        Lot: B3-N9.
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

    polled = poll()
    counts = validate(polled)
    n_typed = type_and_feature(polled, counts)
    scored = score_batch(polled, n_typed)
    alerted = raise_and_notify_fraud(scored)
    closed = close_run(polled, counts, alerted)
    # (3c) of diagram 3.3: the controls, then the operations channel. After
    # close_run, because the controls read the counters it writes.
    raise_and_notify_ops(check(closed))


ingest_realtime()
