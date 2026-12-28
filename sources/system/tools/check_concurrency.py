"""Two executions of the same write at the same instant: the database decides.

Block: B32.
Lot: B32-L4A.
Competency: B32-C2, B32-C5.
Covers: B32-EC5-04.

What it shows. Every write of the pipeline is idempotent when it is REPEATED
(D1, appendix D). Executed twice at once -- two schedulers, a run started by
hand beside the scheduled one -- a check made before writing proves nothing:
both executions see "absent" and both write. What holds is the unique
constraint, checked by PostgreSQL inside the write itself. This tool opens two
sessions under fd_ingest, makes the first one write a key and keep its
transaction open, and makes the second one write the same key:

  - the raw zone, UNIQUE (batch_id, line_no): the same line of the same batch,
    as two executions of one retried run would write it;
  - the queue, PRIMARY KEY (batch_id) with ON CONFLICT DO NOTHING: the entry of
    that batch, as record_received writes it.

The second session WAITS for the first one's outcome instead of writing beside
it, and gives up after --lock-timeout seconds (LockNotAvailable). Had the first
one committed, the second would get unique_violation in the raw zone and
nothing at all in the queue -- PostgreSQL's rule for a unique index, which this
wait is the visible half of. Either way, one row.

NOTHING IS KEPT, and that is why it may run against the real database. Both
sessions ROLL BACK, always, and neither ever commits; the batch is a fresh
uuid4 that nothing else uses. The one trace is a value of the raw_id sequence
spent by the rolled-back insert: a gap, which sequences tolerate by design.
db.connect would commit on a clean exit, so each session is rolled back
explicitly before it closes.

Usage, from the scheduler container:
    python3 /opt/project/tools/check_concurrency.py [--lock-timeout=3]
Exit: 0 every second write was held, 1 a second write went through (rolled
back all the same), 2 error.
"""
from __future__ import annotations

import argparse
import time
import uuid

__all__ = ["main"]

# Internal, read by the unit tests, not exported:
#   _SCENARIOS, _run_scenario

# --- local constants ---------------------------------------------------------

_SOURCE = "check-concurrency"

# (label, statement). %(batch)s is the fresh batch of this check.
_SCENARIOS = (
    ("zone brute, UNIQUE (batch_id, line_no)",
     "INSERT INTO fd_raw_events (batch_id, source, line_no, payload) "
     "VALUES (%(batch)s, %(source)s, 1, '{}'::jsonb)"),
    ("file des lots, PRIMARY KEY (batch_id), ON CONFLICT DO NOTHING",
     "INSERT INTO fd_stream_batches (batch_id, received_at, n_lines) "
     "VALUES (%(batch)s, now(), 1) ON CONFLICT (batch_id) DO NOTHING"),
)


def _run_scenario(first, second, statement: str, params: dict,
                  lock_timeout_s: int) -> tuple[bool, float]:
    """Write with `first`, keep it open, write the same key with `second`.

    Returns (held, waited_s): held is True when the second write had to wait
    and gave up. Both sessions are rolled back before returning, whatever
    happens.
    """
    import psycopg

    try:
        first.execute(statement, params)
        # SET LOCAL: for this transaction only, gone with its rollback.
        second.execute("SET LOCAL lock_timeout = '%ds'" % lock_timeout_s)
        started = time.monotonic()
        try:
            second.execute(statement, params)
        except psycopg.errors.LockNotAvailable:
            return True, time.monotonic() - started
        return False, time.monotonic() - started
    finally:
        second.rollback()
        first.rollback()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lock-timeout", type=int, default=3,
                        help="attente maximale de la seconde session, en s")
    args = parser.parse_args(argv)

    from fraud import config, db

    settings = config.load()
    params = {"batch": uuid.uuid4(), "source": _SOURCE}
    print("Lot d'essai %s, jamais valide (rollback des deux sessions)."
          % params["batch"])
    failures = 0
    try:
        with db.connect("fd_ingest", settings) as first, \
                db.connect("fd_ingest", settings) as second:
            try:
                for label, statement in _SCENARIOS:
                    held, waited = _run_scenario(first, second, statement,
                                                 params, args.lock_timeout)
                    if held:
                        print("ok      %s : la seconde ecriture attend l'issue "
                              "de la premiere (%.1f s), elle ne s'ajoute pas "
                              "a cote" % (label, waited))
                    else:
                        failures += 1
                        print("ECHEC   %s : la seconde ecriture est passee "
                              "sans attendre (annulee quand meme)" % label)
            finally:
                # db.connect commits on a clean exit: nothing must be left
                # for it to commit.
                second.rollback()
                first.rollback()
    except Exception as problem:            # noqa: BLE001 -- reported, exit 2
        print("Erreur : %s" % problem)
        return 2
    print()
    print("Rien n'a ete enregistre." if not failures else
          "%d scenario(s) en echec. Rien n'a ete enregistre." % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
