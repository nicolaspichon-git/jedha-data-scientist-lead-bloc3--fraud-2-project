"""One real-time ingestion cycle, run by hand.

Block: B3.
Lot: B3-N2.
Competency: B32-C2, B32-C5.
Covers: B32-EE1-01, B32-EE3-01, B32-EI2-01, B32-EC4-03, B32-EC5-06.

Why this exists rather than a DAG. The DAG is lot B3-N7. B3-N2's acceptance criterion
is that a deliberately corrupted response reaches the quarantine with its coded
reason and that the counters close -- which is about validation, not about
orchestration. This runner exercises exactly that chain, and B3-N7 will wrap the
same functions without rewriting any of them.

The counter closure, and a decision it forces. fd_pipeline_runs carries
CHECK (n_read = n_valid + n_rejected). For a stream, what is "read"? The
readings written to the raw zone -- a failed HTTP call is not a read line, since
it produced no record. The failed calls are counted and logged separately, and
they belong to B3-N8's acceptance rather than to this closure.

Under the producer's `since` contract (B32-L1B) it asks, as dag_ingest does,
for every transaction due since the last one stored, so it resumes where the
DAG stopped and the DAG resumes after it: the two never read the same
transaction. Kept rather than removed with the former API because the
quarantine demonstration (`fd-manager ingest -Corrupt`, sql/demo/) runs on it.
Pause dag_ingest first, or the two may ask the same since in the same minute.

Usage, from the scheduler container:
    python3 /opt/project/tools/ingest_once.py [--corrupt]
"""
from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import logging
import os
import sys
import time

__all__ = ["main"]

logging.basicConfig(level=logging.INFO, format="%(levelname)-7s %(message)s")
log = logging.getLogger("ingest_once")

# --- local constants ---------------------------------------------------------

# The journal's name for this tool's runs: a run is (dag_id, run_id) (B32-L3).
_DAG_ID = "ingest_once"

# How long --corrupt waits for a transaction to arrive, and how often it asks:
# about two are due a minute (1.6 at night), and the producer accepts ten
# calls a minute.
_WAIT_FOR_ROW_S = 180
_WAIT_STEP_S = 15


def _corrupt(reading):
    """Break one reading on purpose, for B32-EC5-06.

    Two defects at once, of both classes: an amount in letters (a field defect)
    and a missing mandatory column (a schema defect). One line, several reasons
    -- which is what UNIQUE (batch_id, line_no, reason_code) was built for.
    """
    broken = dict(reading.row)
    broken["amt"] = "beaucoup"
    broken.pop("merchant", None)
    object.__setattr__(reading, "row", broken)
    return reading


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="One real-time ingestion cycle: poll, raw zone, validate, "
                    "quarantine, type, verdict, counters.",
        epilog="--corrupt breaks the last reading on purpose, to show that a "
               "bad response reaches the quarantine with its coded reason "
               "instead of entering fd_transactions.")
    parser.add_argument("--corrupt", action="store_true",
                        help="break the last reading, for B32-EC5-06")
    args = parser.parse_args(argv)

    # No truth, NO verdicts: tests/test_leak.py reads these imports, so the
    # separation is checked and not merely described.
    from fraud import (checks, config, db, features, health, notify,
                       quarantine, raw, runs, score, stream, transform)

    settings = config.load()
    run_id = "manual__%s" % dt.datetime.now(dt.timezone.utc).strftime(
        "%Y%m%dT%H%M%S")
    batch_id = raw.batch_id_for(run_id, dag_id=_DAG_ID)

    # --- collect (B3-N1, B32-L1B): one `since` call, as dag_ingest makes it
    with db.connect("fd_ingest") as conn:
        since = stream.resume_since(conn, settings.stream_start,
                                    settings.clock_tolerance_s)
        conn.commit()
    log.info("run %s, batch %s, since %d", run_id, batch_id, since)

    # WITH --corrupt, wait for a row to break. Under the `since` contract a call
    # returns only what is due since the last row stored -- about two a
    # minute, and nothing at all right after dag_ingest's own run. The
    # demonstration then had nothing to corrupt and showed no rejected line
    # (2026-12-09). So it asks again every _WAIT_STEP_S, within the limiter
    # (ten calls a minute), for at most _WAIT_FOR_ROW_S.
    deadline = time.monotonic() + (_WAIT_FOR_ROW_S if args.corrupt else 0)
    gap = None
    while True:
        fetch = stream.fetch_since(settings.api_endpoint, since,
                                   settings.resume_window_s,
                                   settings.max_rows_per_run,
                                   timeout=settings.api_timeout_s,
                                   budget_s=settings.poll_budget_s,
                                   token=settings.producer_auth_token)
        if not fetch.ok:
            log.error("appel en echec : %s. Rien a ingerer ; rien n'est "
                      "perdu, le prochain appel repart du meme since.",
                      fetch.error)
            return 1
        if fetch.gap is not None:
            gap = fetch.gap
            log.warning("422 : transactions perdues entre %d et %d", *gap)
        since = fetch.since_ms
        readings = stream.first_rows(fetch.readings, settings.max_rows_per_run)
        if readings or time.monotonic() >= deadline:
            break
        log.info("aucune transaction due depuis %d ; nouvel essai dans %d s "
                 "(il faut une ligne a corrompre)", since, _WAIT_STEP_S)
        time.sleep(_WAIT_STEP_S)
    if gap is not None and fetch.gap is None:
        fetch = dataclasses.replace(fetch, gap=gap)
    if not readings:
        if args.corrupt:
            log.error("aucune transaction due en %d s : rien a corrompre. "
                      "dag_ingest est-il en pause, et le producteur sert-il "
                      "(GET /status) ?", _WAIT_FOR_ROW_S)
            return 1
        log.info("aucune transaction due depuis %d : rien a ingerer.",
                 fetch.since_ms)
        return 0
    if args.corrupt:
        _corrupt(readings[-1])
        log.warning("la derniere lecture a ete corrompue volontairement (B32-EC5-06)")

    with db.connect("fd_ingest") as conn:
        runs.start(conn, run_id, _DAG_ID)
        runs.set_batch(conn, run_id, batch_id, dag_id=_DAG_ID)

        # --- raw zone (B3-N1)
        n_read = stream.write_batch(conn, batch_id, readings)
        runs.record_batch_digest(conn, run_id, batch_id, dag_id=_DAG_ID)  # B3-S5/B3-Q1

        # --- validate and quarantine (B3-N2)
        accepted, items = stream.validate(
            readings, settings.max_amount, settings.clock_tolerance_s)
        rejected_lines, reason_rows = quarantine.write(conn, batch_id, items)

        # --- type, pseudonymise, verdict (B3-N3, reusing B3-L3 and B3-L5 unchanged)
        skip = {rank for rank, _, _ in items}
        records = stream.valid_records(readings)
        # STREAM_PROFILE, and the same one for both: the FK from
        # fd_ground_truth to fd_transactions is on txn_id, so two derivations
        # would break every verdict.
        n_typed = transform.load_transactions(
            conn, batch_id, records, settings.pepper, skip,
            profile=checks.STREAM_PROFILE)
        # B3-N3: the per-row mode, in anger for the first time. Scoped to the
        # batch, which is sound only because every stream transaction is later
        # than everything stored -- and apply_batch CHECKS that rather than
        # assuming it.
        n_features = features.apply_batch(conn, batch_id)

        # --- score (B3-N4). No verdict exists for these transactions yet: B3-N6
        # moved the write into its own daily DAG, so the scoring could not
        # reach a label even by changing this file. It reads fd_transactions,
        # which has no column to hold one.
        #
        # A tracking server that is down loses the scoring, not the ingestion:
        # the transactions, their features and their verdicts are already
        # written, and a replay of the batch scores them. So the failure is
        # reported and the cycle continues.
        n_scored = 0
        try:
            # From the environment, as dag_train reads it: the URI
            # is infrastructure, so it lives in docker-compose.yml and
            # not in governance.yml, which holds decisions.
            scorer = score.load(
                settings,
                tracking_uri=os.environ.get("MLFLOW_TRACKING_URI"))
            frame = score.rows_to_score(conn, batch_id)
            if len(frame):
                rows = score.as_rows(frame, scorer.scores(frame), scorer)
                n_scored = score.write(conn, rows)
                flagged = sum(1 for row in rows if row["flagged"])
                log.info("score %d transaction(s) avec %s v%s, seuil %.2f : "
                         "%d au-dessus", n_scored, score.registry.REGISTERED_NAME,
                         scorer.model_version, scorer.threshold, flagged)
            else:
                log.info("aucune ligne a scorer dans ce lot")
        except Exception as problem:            # noqa: BLE001
            log.warning("scoring non effectue : %s", problem)
            log.warning("l'ingestion se poursuit ; rejouer le lot scorera "
                        "ces transactions")

        # No verdict is written here, and its absence is the fourth guarantee
        # of B3-N6. The API delivers is_fraud in the same payload as the features,
        # so the label sits one line of code away from the scoring; moving the
        # write into its own daily DAG (dag_ingest_verdicts) means a change to
        # the scoring cannot reach the verdict code even by accident, which a
        # shared task cannot promise.
        #
        # Nothing is lost by waiting: the verdict is not due for the declared
        # delay anyway, the raw zone keeps the payload append-only, and the
        # daily run repairs every batch that has none -- self-healing like B3-N5's
        # alert raising.
        #
        # To see it now:  .\fd-manager.ps1 verdicts

        # --- the closure
        runs.record_counts(conn, run_id, n_read=n_read,
                           n_valid=len(accepted), n_rejected=rejected_lines,
                           dag_id=_DAG_ID)
        runs.finish(conn, run_id, "success", dag_id=_DAG_ID)
        conn.commit()
        # The producer's signals, as dag_ingest sends them (a gap, a return
        # to normal). After the commit: the rows are safe whatever happens.
        health.notify_stream(conn, settings, _DAG_ID, run_id, fetch)

        # --- alert and notify (B3-N5), after the commit of the ingestion.
        #
        # Deliberately outside the ingestion's transaction. Notifying commits
        # per alert -- which is what bounds a crash to one duplicated
        # notification instead of re-sending everything already delivered -- and
        # a notifier that committed inside the cycle would publish a half-done
        # ingestion. Raising an alert is also self-healing (it scans every
        # flagged score, not this batch), so a failure here is repaired by the
        # next run rather than lost.
        try:
            n_raised = notify.raise_alerts(conn)
            conn.commit()
            report = notify.notify(conn, settings)
            log.info("notification : %s", notify.render(report))
        except Exception as problem:            # noqa: BLE001
            log.error("alerte ou notification en echec : %r", problem)
            log.error("les transactions, scores et verdicts sont deja "
                      "enregistres ; le prochain passage reprend les alertes.")
            n_raised = 0

        # After the commit, and guarded. The breakdown is REPORTING, not work:
        # the first version displayed it inside the transaction and a wrong
        # tuple unpacking there rolled back a perfectly good ingestion --
        # quarantine included, which is why nothing was found in the table.
        if rejected_lines:
            log.info("")
            log.info("quarantaine : %d ligne(s), %d motif(s)",
                     rejected_lines, reason_rows)
            try:
                for reason_class, code, rows, lines in quarantine.breakdown(
                        conn, batch_id):
                    log.info("  %-7s %-24s %d motif(s) sur %d ligne(s)",
                             reason_class, code, rows, lines)
            except Exception as problem:            # noqa: BLE001
                log.warning("  detail indisponible : %s", problem)

        # B3-L4's reconciliation, replayed. B3-S3 is the first process that DEPENDS
        # on the two modes agreeing: the backfill wrote the history, the per-row
        # function wrote this batch, and a divergence would mean the model is
        # scored on values it was not trained on.
        log.info("...calcul de reconciliation en cours...")
        divergences = features.reconcile(conn)
        if divergences:
            log.error("RECONCILIATION B3-L4 EN ECHEC : %d divergence(s)",
                      len(divergences))
            for row in divergences[:5]:
                log.error("  %s", row)
            return 1
        strata = features.coverage(conn)
        log.info("reconciliation B3-L4 : aucune divergence, strates %s", strata)

    log.info("")
    log.info("lu %d, valide %d, rejete %d  ->  %d transaction(s), "
             "%d features, %d score(s), %d alerte(s)",
             n_read, len(accepted), rejected_lines, n_typed, n_features,
             n_scored, n_raised)
    log.info("aucun verdict ecrit : c'est le DAG dag_ingest_verdicts, "
             "quotidien, qui s'en charge (B3-N6)")
    log.info("appel(s) au producteur : %d, since %d", fetch.calls,
             fetch.since_ms)
    log.info("")
    log.info("batch %s", batch_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
