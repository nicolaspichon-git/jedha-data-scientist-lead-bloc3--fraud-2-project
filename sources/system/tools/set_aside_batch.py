"""Set a stream batch aside: the queue goes on without it. The operator's act.

Block: B32.
Lot: B32-L4B.
Competency: B32-C4.
Covers: B32-EC4-03, B32-EC5-04.

Why it exists. Since B32-L4B the raw zone is a queue typed oldest first, which
stops at the first failure: that is what keeps the features right. The price is
that a batch failing at every run -- a corrupt payload, a defect the code cannot
get past -- holds every batch after it, and the `backlog` control goes red ten
minutes later. This is the way out, and the only one: the pipeline never sets a
batch aside by itself (fd_ingest holds no grant on skipped_at).

What it does, and does not. It marks the batch in fd_stream_batches, with a
reason, under the owner; the next run types the batches after it. Nothing is
deleted: the raw lines stay and are purged at their declared age like any
other. The lines of the batch will be stored nowhere, which the volume
invariant reports over its window -- the setting aside is a decision, not a
repair -- and the operations channel is told, every time.

--apply is the confirmation. Without it the batch is shown and nothing changes.

Usage, from the scheduler container (fd-manager set-aside):
    python3 /opt/project/tools/set_aside_batch.py <batch_id> --reason=<motif>
                                                  [--apply]
Exit: 0 set aside (or shown), 2 refused, 1 error.
"""
from __future__ import annotations

import argparse
import logging
import uuid

__all__ = ["main"]

logging.basicConfig(level=logging.INFO, format="%(levelname)-7s %(message)s")
log = logging.getLogger("set_aside_batch")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch_id", help="le lot a ecarter")
    parser.add_argument("--reason", default="",
                        help="le motif, sur une ligne (obligatoire avec --apply)")
    parser.add_argument("--apply", action="store_true",
                        help="confirmation explicite : ecarter le lot")
    args = parser.parse_args(argv)
    try:
        batch_id = uuid.UUID(args.batch_id)
    except ValueError:
        print("identifiant de lot attendu (uuid), lu %r." % args.batch_id)
        return 1

    from fraud import backlog, config, db, health

    settings = config.load()

    # Under the owner (role None): the only role that may set a batch aside.
    with db.connect(None, settings) as conn:
        state = backlog.state_of(conn, batch_id)
        if state is not None:
            print(backlog.render_state(state))
            print()
        why = backlog.refusal(state, args.reason)
        # A refusal of the batch holds in the dry run too; one of the reason
        # only stops --apply, so the batch can be looked at before writing it.
        if why is not None and (args.apply or state is None
                                or state.stage in ("ecarte", "traite")):
            print("Refuse : %s." % why)
            return 2
        if not args.apply:
            if why is not None:
                print("Avec --apply, ce serait refuse : %s." % why)
            print("Rien n'a ete ecarte : --apply est la confirmation, avec "
                  "--reason=<motif>.")
            return 0

        backlog.set_aside(conn, batch_id, args.reason)
        conn.commit()
        print("Lot ecarte. La prochaine execution de dag_ingest type les lots "
              "suivants.")

        # Told on the operations channel. SET ASIDE FIRST, then told: the act
        # is the record, and a channel that fails must not undo it. A message
        # that did not leave is not journaled, and the exit code says so.
        detail, facts = backlog.set_aside_signal(state, args.reason)
        transition = health.Transition("backlog", health.ALERT, detail)
        payload = health.payload_of(transition, {
            "run_id": None, "dag_id": health.WATCHED_DAG,
            "window_minutes": None, "facts": facts},
            settings.forbidden_fields)
        try:
            health.channel_of(settings.ops_channel)(payload, settings)
        except Exception as problem:            # noqa: BLE001
            log.error("canal d'exploitation %r en echec : %s",
                      settings.ops_channel, problem)
            print("ATTENTION : le lot est ecarte, mais le message n'est pas "
                  "parti. Prevenir a la main.")
            return 1
        health.journal(conn, payload, settings.ops_channel)
        conn.commit()
        print("Canal d'exploitation prevenu (%s)." % settings.ops_channel)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
