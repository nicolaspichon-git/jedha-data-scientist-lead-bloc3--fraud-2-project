"""The queue of stream batches: what is still to type, what is still to score.

Block: B32.
Lot: B32-L4B.
Competency: B32-C2, B32-C4.
Covers: B32-EC4-03, B32-EC5-04, B32-EC5-05, B32-EC3-06.

The raw zone is a queue since L4B (option A, decided 17 December 2026). Until
then each dag_ingest run processed its batch and nothing else: a run failing
after the poll left a batch that the next run never looked at, and that
features.apply_batch then refused to type once a later batch existed. Now:

  - the poll records the batch here, in the commit that writes the raw zone;
  - the typing takes every batch still to type, oldest first, within
    realtime.max_rows_per_run lines, and stops at the first failure -- typing
    out of order would leave stale features on the rows that follow;
  - the scoring takes every typed batch not yet scored, whatever run received
    it: a tracking server that is down no longer holds the typing, and the
    scoring catches up by itself when it returns;
  - each batch is committed on its own, so a run cut by its two-minute timeout
    keeps what it finished, and the next run resumes after it.

Progress lives in fd_stream_batches (sql/ddl/095_stream_batches.sql), never in
fd_pipeline_runs: a Clear in Airflow rewrites a run's state, and on 17 December
the journal lost the fact that six batches had waited an hour and a half.
"""
from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Callable, Iterable

if TYPE_CHECKING:
    import psycopg

__all__ = [
    "Drained", "BatchState", "record_received", "to_type", "to_score",
    "mark_typed", "mark_scored", "validation_order", "drain", "state_of",
    "render_state", "refusal", "set_aside", "set_aside_signal",
]

log = logging.getLogger(__name__)

# --- local constants ---------------------------------------------------------

_TO_TYPE_SQL = "stream/batches_to_type.sql"
_TO_SCORE_SQL = "stream/batches_to_score.sql"
_TYPED_SQL = "stream/batch_typed.sql"
_SCORED_SQL = "stream/batch_scored.sql"

_RECEIVED = ("INSERT INTO fd_stream_batches (batch_id, received_at, n_lines) "
             "VALUES (%s, now(), %s) ON CONFLICT (batch_id) DO NOTHING")

_STATE_SQL = "stream/batch_state.sql"
_SET_ASIDE_SQL = "stream/batch_set_aside.sql"

# A reason is written for the next reader of fd_stream_batches and travels to
# the operations channel: one line, long enough to say something, short enough
# to stay a reason and not become a report.
_REASON_MIN, _REASON_MAX = 10, 200


def record_received(conn: "psycopg.Connection", batch_id: uuid.UUID,
                    n_lines: int) -> None:
    """Enter a batch in the queue. Called by the poll, in the transaction that
    writes the raw zone, so a batch is never received without being queued.

    Idempotent: a retried poll writes the same batch_id (raw.batch_id_for).
    An empty answer writes nothing to the raw zone and is not queued.
    """
    if n_lines <= 0:
        return
    with conn.cursor() as cur:
        cur.execute(_RECEIVED, (batch_id, n_lines))


def _queue(conn, relative: str, max_rows: int) -> list[uuid.UUID]:
    from fraud import db

    return [row[0] for row in db.query_file(conn, relative, max_rows=max_rows)]


def to_type(conn: "psycopg.Connection", max_rows: int) -> list[uuid.UUID]:
    """The batches still to type, OLDEST FIRST, within max_rows lines.

    At least one batch whatever its size, so a batch larger than the cap is
    not stuck behind it for ever. Set-aside batches are not offered.
    """
    return _queue(conn, _TO_TYPE_SQL, max_rows)


def to_score(conn: "psycopg.Connection", max_rows: int) -> list[uuid.UUID]:
    """The typed batches not yet scored, oldest first, within max_rows lines."""
    return _queue(conn, _TO_SCORE_SQL, max_rows)


def mark_typed(conn: "psycopg.Connection", batch_id: uuid.UUID) -> None:
    """The batch is typed: in the same transaction as its rows and features.

    A batch whose every line went to the quarantine has nothing to score; it is
    marked scored at once, read from the data and not from a counter.
    """
    from fraud import db

    if db.execute_file(conn, _TYPED_SQL, batch_id=batch_id) != 1:
        raise RuntimeError(
            "lot %s : absent de fd_stream_batches ou deja type. Le sondage "
            "l'inscrit dans la file ; un lot type deux fois signalerait deux "
            "traitements concurrents." % batch_id)


def mark_scored(conn: "psycopg.Connection", batch_id: uuid.UUID) -> bool:
    """Mark the batch scored if every one of its transactions holds a score.

    Returns False when some still lack one -- a transaction without features
    is not scored (sql/scoring/rows_to_score.sql) -- and the batch stays in
    the queue, visible, rather than being declared done.
    """
    from fraud import db

    return db.execute_file(conn, _SCORED_SQL, batch_id=batch_id) == 1


def validation_order(queue: list, own, n_read: int) -> list:
    """The batches validate goes through: the queue, then the run's own batch
    if the cap left it out.

    Its own batch is always validated, because its counters close the run
    (n_read = n_valid + n_rejected, a CHECK on fd_pipeline_runs); it is TYPED
    only when its turn in the queue comes. An empty answer has no batch.
    """
    order = list(queue)
    if n_read and own not in order:
        order.append(own)
    return order


@dataclass
class Drained:
    """What a pass over the queue did: the batches done, in order, with what
    each step returned, and the first batch that failed, if any -- the ones
    after it were not attempted."""

    done: list = field(default_factory=list)
    results: dict = field(default_factory=dict)
    failed: object = None
    error: BaseException | None = None

    def raise_if_failed(self, stage: str) -> None:
        if self.failed is None:
            return
        raise RuntimeError(
            "%s : le lot %s a echoue (%s: %s). %d lot(s) avant lui sont "
            "enregistres ; les suivants attendent la prochaine execution, qui "
            "reprendra a ce lot." % (stage, self.failed,
                                     type(self.error).__name__, self.error,
                                     len(self.done))) from self.error


def drain(batches: Iterable, step: Callable[[object], object],
          conn=None) -> Drained:
    """Run step on each batch IN ORDER, one transaction per batch, and stop at
    the first failure.

    With a connection, each batch is COMMITTED as soon as its step returns, and
    rolled back if it raises: what is done stays done, a run cut by its timeout
    keeps it, and a failed batch leaves nothing half-written. Nothing is
    swallowed: the caller raises with raise_if_failed, and the task goes red.
    """
    result = Drained()
    for batch in batches:
        try:
            value = step(batch)
            if conn is not None:
                conn.commit()
        except Exception as exc:  # noqa: BLE001 -- re-raised by the caller
            if conn is not None:
                conn.rollback()
            log.error("lot %s : echec, la file s'arrete ici (%s)", batch, exc)
            result.failed, result.error = batch, exc
            return result
        result.done.append(batch)
        result.results[batch] = value
    return result


# --- setting a batch aside: the operator's act (B32-L4B, step 4) -------------


@dataclass(frozen=True)
class BatchState:
    """One batch of the queue, as the operator decides on it."""

    batch_id: str
    received_at: object
    n_lines: int
    typed_at: object
    scored_at: object
    skipped_at: object
    skip_reason: str | None
    at_head: bool

    @property
    def stage(self) -> str:
        if self.skipped_at is not None:
            return "ecarte"
        if self.typed_at is None:
            return "a typer"
        if self.scored_at is None:
            return "a scorer"
        return "traite"


def state_of(conn: "psycopg.Connection", batch_id) -> BatchState | None:
    """The batch as the queue holds it, or None when the queue has no such batch."""
    from fraud import db

    rows = db.query_file(conn, _STATE_SQL, batch_id=batch_id)
    if not rows:
        return None
    return BatchState(str(batch_id), *rows[0])


def render_state(state: BatchState) -> str:
    """What the operator reads before deciding."""
    lines = ["lot %s" % state.batch_id,
             "  recu le       %s, %d ligne(s)" % (state.received_at,
                                                   state.n_lines),
             "  etape         %s" % state.stage]
    if state.typed_at is not None:
        lines.append("  type le       %s" % state.typed_at)
    if state.scored_at is not None:
        lines.append("  score le      %s" % state.scored_at)
    if state.skipped_at is not None:
        lines.append("  ecarte le     %s : %s" % (state.skipped_at,
                                                  state.skip_reason))
    if state.stage in ("a typer", "a scorer"):
        lines.append("  tete de file  %s" % (
            "oui : c'est sur lui que chaque execution s'arrete"
            if state.at_head else
            "non : un lot plus ancien attend avant lui"))
    return "\n".join(lines)


def refusal(state: BatchState | None, reason: str) -> str | None:
    """Why this batch cannot be set aside with this reason, or None.

    Pure, so every refusal is tested without a database.
    """
    if state is None:
        return ("ce lot n'est pas dans la file (fd_stream_batches) : un lot "
                "vide n'y entre pas, un lot de l'historique non plus")
    if state.skipped_at is not None:
        return "ce lot est deja ecarte, le %s : %s" % (state.skipped_at,
                                                       state.skip_reason)
    if state.scored_at is not None:
        return "ce lot est traite (type et score) : il n'y a rien a ecarter"
    text = (reason or "").strip()
    if "\n" in text or "\r" in text:
        return "le motif tient sur une ligne"
    if len(text) < _REASON_MIN:
        return ("le motif est obligatoire, %d caracteres au moins : il est "
                "lu par le prochain exploitant, et envoye sur le canal "
                "d'exploitation" % _REASON_MIN)
    if len(text) > _REASON_MAX:
        return ("le motif tient en %d caracteres au plus ; le detail a sa "
                "place dans le journal d'incident" % _REASON_MAX)
    return None


def set_aside(conn: "psycopg.Connection", batch_id, reason: str) -> None:
    """Set the batch aside. Under the owner: fd_ingest cannot.

    Exactly one row, or the batch changed between the decision and the act --
    a run typed or scored it meanwhile -- and nothing is written.
    """
    from fraud import db

    if db.execute_file(conn, _SET_ASIDE_SQL, batch_id=batch_id,
                       reason=reason.strip()) != 1:
        raise RuntimeError(
            "lot %s : il a change d'etat pendant la decision (deja ecarte, ou "
            "score entre-temps) ; rien n'a ete ecrit" % batch_id)


def set_aside_signal(state: BatchState, reason: str) -> tuple[str, dict]:
    """(detail, facts) of the message sent to the operations channel.

    An ALERT, and an event: lines were read and will be stored nowhere -- the
    volume invariant will say so over its window -- and every setting aside
    is told, each time, like a loss to a 422.
    """
    detail = ("lot %s ecarte par l'exploitant (%s, %d ligne(s) recue(s) le %s) "
              ": %s" % (state.batch_id, state.stage, state.n_lines,
                        state.received_at, reason.strip()))
    return detail, {"lines_set_aside": state.n_lines}
