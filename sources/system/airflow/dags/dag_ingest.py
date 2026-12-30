"""B3-S3 / B3-N7: the real-time ingestion, one run a minute.

Block: B3.
Lot: B3-N7.
Competency: B32-C1, B32-C2, B32-C3, B32-C4.
Covers: B32-EE1-01, B32-EE3-01, B32-EE1-03, B32-EI2-01, B32-EI2-04, B32-EI1-01, B32-EC3-02, B32-EC4-03, B32-EC5-04, B32-EC5-05, B32-EC3-03.

The raw zone is the hand-off between the tasks, by design.
Airflow passes JSON between tasks, not Python objects, so the readings cannot
travel. They do not need to: the poll writes them to fd_raw_events -- durable
and append-only -- and every later task re-reads from there. Two consequences
that matter more than the plumbing:

  The poll is the only task that touches the network. It is the one task with
  no retry: a failed call loses nothing (the next run asks again from the same
  since), so retrying inside the run would only spend the minute. Everything
  after it is replayable from the table, and those tasks do retry.

  A failure downstream loses nothing. The transactions are already in the raw
  zone, and since B32-L4B the raw zone is a queue: the next run types, scores
  and alerts them, with no replay to run by hand.

THE QUEUE (B32-L4B, fraud/backlog.py). Until 17 December 2026 each run
processed its batch and nothing else: a run that failed after the poll left a
batch nobody looked at again, and that features.apply_batch then refused to
type once a later batch existed. Now the poll records its batch in
fd_stream_batches, in the commit that writes the raw zone; the typing takes
every batch still to type, OLDEST FIRST, within realtime.max_rows_per_run lines,
and stops at the first failure; the scoring takes every typed batch not yet
scored, whatever run received it. Each batch commits on its own, so a run cut
by its timeout keeps what it finished. On 17 December a full disk stopped the
scoring for an hour: six batches waited, and were recovered by hand because
they happened to be typed already. With the queue, nothing to recover.

SIX TASKS. The first breakdown of B3-S3 named five; scoring was separated from
typing in B3-N7, because a tracking server that is down must show as a RED TASK
and not as a warning line inside a green run. B3-N9 added two more, stage (3c)
of diagram 3.3 -- the controls and the operations channel -- which that diagram
specified and that first breakdown did not list (see fraud/health.py for what
the traceability table could not see). B32-L3 moved those two to dag_watch: a
control inside this DAG cannot say that this DAG has stopped, and that is the
very case the freshness control exists for.

The two audiences are two DAGs, which is why raise_and_notify_fraud is named for
its reader. It tells the analyst a transaction was flagged, under a capacity of
100 a day. dag_watch tells the pipeline owner that a state of the chain changed.
Same channel interface, deliberately different destinations: governance.yml
and .env refuse two equal ones, because an analyst who receives pipeline
messages stops reading alerts.

THE CONTRACT, since B32-L1B: the producer of fraud-2 (B32-D1, section 1.1.6).
One run a minute makes one call, GET /current-transactions?since=<ms>, and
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

XCom carries JSON, so batch_id travels as a string and every task that
receives it converts back with uuid.UUID() before handing it to a function.
dag_load_history has done this at the top of three tasks since B3-L2; I had read
that and not applied it, and raw.read_batch failed on
"'str' object has no attribute 'hex'" -- deep inside, naming nothing. It now
refuses a non-UUID with a message that names the fix.

A failure is closed by a callback on the DAG and not by a task carrying
trigger_rule="one_failed", which is what B3-N7 first wrote. That rule needs an
upstream task in the failed state and the scheduler to place one more task; the
dagrun_timeout below fails the run and kills what is running, so the marking
task could be skipped in exactly the case the two-minute timeout exists to
catch, leaving the row in 'running' -- the hole the marking exists to close.
dag_load_history has used the callback since B3-L2; this DAG had invented a second
convention for the same job. See _mark_failed.

No verdict is written here. That is B3-N6's fourth guarantee: the write lives in
dag_ingest_verdicts, daily, sharing no task with the scoring. tests/test_leak.py
reads these imports to check it.
"""
from __future__ import annotations

import datetime as dt
import logging
import os

import pendulum
from airflow.decorators import dag, task

__all__ = ["ingest_realtime"]

log = logging.getLogger(__name__)

# --- local constants ---------------------------------------------------------

_DAG_ID = "dag_ingest"


def _mark_failed(context) -> None:
    """Close the run as FAILED. A callback must never raise.

    Without this the guard of B3-M1 COUNTS WRONG. It reads fd_pipeline_runs and
    counts state = 'success' and state = 'failed'; a run abandoned in 'running'
    is in neither, so a window of 1,440 runs a day could be full of silent
    failures and still look like a window with no failure at all.

    Why a callback and not a task: see the module docstring. Why the run_id is
    the right key: the poll records the run under str(context["run_id"]), the
    same value Airflow hands this callback.

    And why runs.abandon() AND NOT runs.finish(). B3-N9 hung two control tasks
    after close_run, which records the success. One of them failing would make
    this callback overwrite that success with a failure, and the journal would
    report a failed ingestion while the transactions sit in the table -- which
    B3-M1's guard would then read as a reason to refuse training. abandon() closes
    only what is still running, i.e. what nobody closed. Those tasks are in
    dag_watch since B32-L3; abandon() stays, because it is the right rule
    whatever follows close_run.

    Lot: B3-N9.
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

        One call a run (B32-L1B). The since is read from the raw zone, which
        holds what was received and nothing else, so this task keeps no state:
        a rerun computes the same since and asks the same question.

        NO RETRY, and none is needed. A call that failed stored nothing, so
        the next run asks again from the same since and receives what this one
        missed. The run still FAILS on a failed call, so the journal and the
        controls see a minute lost.

        An empty answer is a success: nothing was due. The run goes on with an
        empty batch and closes with n_read = 0.

        The producer's signals go out here, before anything can fail: a stretch
        lost to a 422, the end of the replay (410), and the return to normal.
        See health.notify_stream for why they are not one of the controls.

        Lot: B3-N7, B32-L1B.
        Competency: B32-C2, B32-C4.
        Covers: B32-EE1-01, B32-EE3-01, B32-EI2-01, B32-EC4-03, B32-EC5-04,
        B32-EI4-01.
        """
        from airflow.operators.python import get_current_context

        from fraud import backlog, config, db, health, raw, runs, stream

        context = get_current_context()
        run_id = str(context["run_id"])
        settings = config.load()
        batch_id = raw.batch_id_for(run_id, dag_id=_DAG_ID)

        with db.connect("fd_ingest") as conn:
            since = stream.resume_since(conn, settings.stream_start,
                                        settings.clock_tolerance_s)
            conn.commit()

        # budget_s: the fetch stays inside the dagrun_timeout, so a silent
        # producer ends in a recorded failure and not in a SIGTERM (18 Nov 2026).
        # A catch-up is cut into runs: the producer serves at most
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
            runs.start(conn, run_id, _DAG_ID)
            runs.set_batch(conn, run_id, batch_id, dag_id=_DAG_ID)
            n_read = stream.write_batch(conn, batch_id, kept) if kept else 0
            if n_read:
                # B3-S5/B3-Q1: the fingerprint is taken where the raw zone is written,
                # in the same transaction, so what was written and what was
                # fingerprinted commit together. A purge refuses a batch
                # without one.
                runs.record_batch_digest(conn, run_id, batch_id, dag_id=_DAG_ID)
                # B32-L4B: queued in the same commit, so a batch is never
                # received without being waited for.
                backlog.record_received(conn, batch_id, n_read)
            conn.commit()
            # After the commit: the rows are safe whatever the channel does.
            signalled = health.notify_stream(conn, settings, _DAG_ID, run_id,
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
        # Nothing read is not an error: n_read = 0 closes the run as an empty
        # success, which the empty_run control does not count.
        return {"run_id": run_id, "batch_id": str(batch_id),
                "n_read": n_read, "since_ms": fetch.since_ms}

    @task
    def validate(polled: dict) -> dict:
        """Validate the batches waiting to be typed, and write the quarantine.

        The queue, not only this run's batch (B32-L4B). Every batch still to
        type, oldest first, within realtime.max_rows_per_run lines: a batch a
        failed run left behind is validated again here, and validation is
        idempotent (the quarantine writes ON CONFLICT DO NOTHING). This run's
        own batch is always validated, even beyond the cap, because its
        counters close the run (n_read = n_valid + n_rejected); it is TYPED
        only when its turn comes.

        Stops at the first failure: the batches before it are committed, the
        task goes red, the next run starts again from that batch.

        Lot: B3-N7, B32-L4B.
        Competency: B32-C2, B32-C5.
        Covers: B32-EE3-01, B32-EC4-03, B32-EC5-04, B32-EC5-06.
        """
        import uuid as _uuid

        from fraud import backlog, config, db, quarantine, raw, stream

        settings = config.load()
        # XCom carries JSON: the identifier arrived as a string.
        own = _uuid.UUID(polled["batch_id"])

        with db.connect("fd_ingest") as conn:
            queue = backlog.to_type(conn, settings.max_rows_per_run)
            conn.commit()
            order = backlog.validation_order(queue, own, polled["n_read"])

            def validate_one(batch_id):
                # The ENVELOPES, not the rows: the clock bound needs our_ms and
                # latency_ms, which the envelope carries. Calling
                # checks.validate_batch on the rows alone was the first draft,
                # and it silently dropped CLOCK_IMPLAUSIBLE from the DAG while
                # the manual runner kept it -- the rule B3-N0 earned by
                # measuring one reading 818 s out, our own process suspended.
                reader = raw.read_batch(conn, batch_id)
                try:
                    envelopes = list(reader)
                finally:
                    reader.close()
                accepted, items = stream.validate_raw(
                    envelopes, settings.max_amount, settings.clock_tolerance_s)
                return quarantine.write(conn, batch_id, items)

            drained = backlog.drain(order, validate_one, conn)
        drained.raise_if_failed("validation")

        n_read = polled["n_read"]
        rejected_lines, reason_rows = drained.results.get(own, (0, 0))
        log.info("file : %d lot(s) valide(s), dont celui de l'execution : lu "
                 "%d, valide %d, rejete %d (%d motif(s))", len(drained.done),
                 n_read, n_read - rejected_lines, rejected_lines, reason_rows)
        return {"n_read": n_read, "n_valid": n_read - rejected_lines,
                "n_rejected": rejected_lines, "reason_rows": reason_rows,
                "queue": [str(batch_id) for batch_id in queue]}

    @task
    def type_and_feature(polled: dict, counts: dict) -> int:
        """Type, pseudonymise, and compute the features of the waiting batches.

        In the order they were received, the queue validate just went through
        (B32-L4B). The features of a batch read the history before it, and
        features.apply_batch refuses a batch older than the latest typed one:
        typing out of order would leave stale features on the rows that
        follow. Each batch is committed with its mark in fd_stream_batches, so
        a run cut by its timeout keeps what it finished.

        Stops at the first failure, red: the batches after it wait, in order,
        for the next run.

        Lot: B3-N7, B32-L4B.
        Competency: B32-C2.
        Covers: B32-EI2-02, B32-EE2-02, B32-EC4-06, B32-EC5-04.
        """
        import uuid as _uuid

        from fraud import (backlog, checks, config, db, features, quarantine,
                           stream, transform)

        settings = config.load()
        own = _uuid.UUID(polled["batch_id"])
        queue = [_uuid.UUID(batch) for batch in counts["queue"]]

        with db.connect("fd_ingest") as conn:

            def type_one(batch_id):
                records = stream.records_from_raw(conn, batch_id)
                # The quarantined lines, read back from the table rather than
                # carried across the task boundary: the one durable record of
                # what was rejected. Passed as `skip`, which is
                # load_transactions' own contract -- filtering the list here
                # would be a second implementation of the same exclusion.
                skip = quarantine.rejected_lines(conn, batch_id)
                n_typed = transform.load_transactions(
                    conn, batch_id, records, settings.pepper, skip,
                    profile=checks.STREAM_PROFILE)
                n_features = features.apply_batch(conn, batch_id)
                # In the same transaction as the rows and their features.
                backlog.mark_typed(conn, batch_id)
                return n_typed, n_features

            drained = backlog.drain(queue, type_one, conn)
        drained.raise_if_failed("typage")

        typed = drained.results
        n_typed = sum(n for n, _ in typed.values())
        log.info("file : %d lot(s) type(s), %d transaction(s), %d features ; "
                 "lot de l'execution %s", len(drained.done), n_typed,
                 sum(f for _, f in typed.values()),
                 "type" if own in typed else "en attente ou vide")
        return n_typed

    @task
    def score_batch(polled: dict, n_typed: int) -> dict:
        """Score every typed batch that waits for it, with the registered model.

        Not tied to this run's batch (B32-L4B): the typed batches not yet
        scored, whatever run received them, oldest first, within
        realtime.max_rows_per_run lines. A tracking server that is down no
        longer holds anything up -- the typing goes on -- and the first run
        after its return scores the backlog. The model is not loaded when
        nothing waits.

        A red task if the registry is unreachable. This is why the task
        is separate: the transactions are already stored, so nothing is lost,
        but the operator must see which stage stopped rather than read a warning
        inside a green run.

        Lot: B3-N7, B32-L4B.
        Competency: B32-C3.
        Covers: B32-EE1-03, B32-EI2-03, B32-EC5-04, B32-EC5-05.
        """
        from fraud import backlog, config, db, score

        settings = config.load()
        done = {"scored": 0, "flagged": 0, "model_version": None}

        with db.connect("fd_ingest") as conn:
            queue = backlog.to_score(conn, settings.max_rows_per_run)
            conn.commit()
            if not queue:
                log.info("aucun lot a scorer")
                return done
            scorer = score.load(
                settings, tracking_uri=os.environ.get("MLFLOW_TRACKING_URI"))
            done["model_version"] = scorer.model_version

            def score_one(batch_id):
                frame = score.rows_to_score(conn, batch_id)
                rows = (score.as_rows(frame, scorer.scores(frame), scorer)
                        if len(frame) else [])
                written = score.write(conn, rows)
                if not backlog.mark_scored(conn, batch_id):
                    log.warning("lot %s : des transactions restent sans score "
                                "(sans features ?) ; il reste dans la file",
                                batch_id)
                return written, sum(1 for row in rows if row["flagged"])

            drained = backlog.drain(queue, score_one, conn)
        drained.raise_if_failed("scoring")

        done["scored"] = sum(w for w, _ in drained.results.values())
        done["flagged"] = sum(f for _, f in drained.results.values())
        log.info("score %d transaction(s) de %d lot(s) avec la version %s, "
                 "seuil %.2f : %d au-dessus", done["scored"], len(drained.done),
                 scorer.model_version, scorer.threshold, done["flagged"])
        return done

    @task
    def raise_and_notify_fraud(scored: dict) -> dict:
        """Raise the alerts and notify THE ANALYST, within the declared capacity.

        Named for its reader since B3-N9, which added the second audience: this
        task notifies a flagged transaction and dag_watch (B32-L3) notifies a
        state of the CHAIN. The queue this one feeds is the one the capacity of
        100 a day exists to protect.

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
                               counts["n_valid"], counts["n_rejected"],
                               dag_id=_DAG_ID)
            runs.finish(conn, polled["run_id"], runs.SUCCESS, dag_id=_DAG_ID)
            conn.commit()
        return {"run_id": polled["run_id"], "alerts": alerted["raised"]}

    polled = poll()
    counts = validate(polled)
    n_typed = type_and_feature(polled, counts)
    scored = score_batch(polled, n_typed)
    alerted = raise_and_notify_fraud(scored)
    # (3c) of diagram 3.3, the controls and the operations channel, run in
    # dag_watch since B32-L3: a control inside this DAG could not say that
    # this DAG had stopped.
    close_run(polled, counts, alerted)


ingest_realtime()
