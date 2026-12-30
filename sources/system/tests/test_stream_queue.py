"""The queue of stream batches, run after run: the behaviour L4B was built for.

Block: B32.
Lot: B32-L4B.
Competency: B32-C2, B32-C5.
Covers: B32-EC4-03, B32-EC5-04, B32-EC5-05, B32-EC3-06.

What is tested. Successive runs of dag_ingest, with failures injected where
they happen in production -- a validation that breaks, a typing that breaks, a
tracking server that is down -- and the questions that matter after them: is
anything left behind, is anything typed out of order, does the queue drain.

HOW. Airflow and PostgreSQL are not in the test environment. The run below
goes through the same calls as the DAG's tasks, in the same order --
record_received, to_type, validation_order, drain, mark_typed, to_score,
mark_scored -- and tests/test_dag_ingest.py pins the DAG's body to those calls.
What stands in for the database is a model of fd_stream_batches written from
the semantics of its queries (sql/stream/*.sql): oldest first, the cap counted
on the lines before each batch, set-aside batches never offered. The queries
themselves were run against PostgreSQL 16 when written (17 December 2026).

The order is checked the way features.apply_batch checks it: typing a batch
older than one already typed raises, as the real refusal does. A scenario that
typed out of order would therefore fail here as it would have failed there.
"""
from __future__ import annotations

import itertools

import pytest

from fraud import backlog

CAP = 2000          # realtime.max_rows_per_run


class _Store:
    """fd_stream_batches and what hangs on it, in memory."""

    def __init__(self):
        self.batches = {}          # id -> dict, in reception order
        self.clock = itertools.count(1)
        self.validated = set()
        self.typed_order = []      # the order typing happened in
        self.scores = 0
        # Failures to inject.
        self.fail_validate = set()
        self.fail_type = set()
        self.registry_down = False

    # --- the queries, as sql/stream/*.sql state them --------------------------
    def record_received(self, conn, batch_id, n_lines):
        if n_lines <= 0:
            return
        self.batches.setdefault(batch_id, dict(
            received=next(self.clock), n=n_lines, typed=None, scored=None,
            skipped=None))

    def _queue(self, max_rows, waiting):
        offered, before = [], 0
        for batch_id, b in self.batches.items():          # received order
            if not waiting(b):
                continue
            if before < max_rows:
                offered.append(batch_id)
            before += b["n"]
        return offered

    def to_type(self, conn, max_rows):
        return self._queue(max_rows, lambda b: b["typed"] is None
                           and b["skipped"] is None)

    def to_score(self, conn, max_rows):
        return self._queue(max_rows, lambda b: b["typed"] is not None
                           and b["scored"] is None and b["skipped"] is None)

    def mark_typed(self, conn, batch_id):
        b = self.batches.get(batch_id)
        if b is None or b["typed"] is not None:
            raise RuntimeError("deja type")
        b["typed"] = next(self.clock)

    def mark_scored(self, conn, batch_id):
        self.batches[batch_id]["scored"] = next(self.clock)
        return True

    # --- what the tasks do with a batch --------------------------------------
    def validate_one(self, batch_id):
        if batch_id in self.fail_validate:
            raise ValueError("validation cassee sur %s" % batch_id)
        self.validated.add(batch_id)
        return (0, 0)

    def type_one(self, batch_id):
        if batch_id in self.fail_type:
            raise ValueError("typage casse sur %s" % batch_id)
        assert batch_id in self.validated, "type before validated"
        # features.apply_batch: refused when a LATER batch is already typed.
        mine = self.batches[batch_id]["received"]
        later = [b for b in self.typed_order
                 if self.batches[b]["received"] > mine]
        if later:
            raise ValueError("apply_batch refuse %s : %s deja type"
                             % (batch_id, later))
        self.mark_typed(None, batch_id)
        self.typed_order.append(batch_id)
        return (self.batches[batch_id]["n"], 0)

    def score_one(self, batch_id):
        if self.registry_down:
            raise ConnectionError("Errno 28, 500 du serveur MLflow")
        self.scores += self.batches[batch_id]["n"]
        self.mark_scored(None, batch_id)
        return (self.batches[batch_id]["n"], 0)

    def waiting(self):
        return [i for i, b in self.batches.items() if b["skipped"] is None
                and (b["typed"] is None or b["scored"] is None)]


class _Conn:
    def commit(self):
        pass

    def rollback(self):
        pass


@pytest.fixture
def store(monkeypatch):
    s = _Store()
    for name in ("record_received", "to_type", "to_score", "mark_typed",
                 "mark_scored"):
        monkeypatch.setattr(backlog, name, getattr(s, name))
    return s


def _run(store, batch_id, n_read, cap=CAP):
    """One dag_ingest run, through the DAG's own calls. Returns the stage that
    went red, or None. A red stage stops the run, as Airflow does."""
    conn = _Conn()
    backlog.record_received(conn, batch_id, n_read)            # poll

    queue = backlog.to_type(conn, cap)                          # validate
    order = backlog.validation_order(queue, batch_id, n_read)
    drained = backlog.drain(order, store.validate_one, conn)
    try:
        drained.raise_if_failed("validation")
    except RuntimeError:
        return "validation"

    drained = backlog.drain(queue, store.type_one, conn)        # type_and_feature
    try:
        drained.raise_if_failed("typage")
    except RuntimeError:
        return "typage"

    queue = backlog.to_score(conn, cap)                         # score_batch
    drained = backlog.drain(queue, store.score_one, conn)
    try:
        drained.raise_if_failed("scoring")
    except RuntimeError:
        return "scoring"
    return None


# --- the defect L4B removes ---------------------------------------------------

def test_a_batch_whose_validation_failed_is_caught_up_by_the_next_run(store):
    """THE ORPHAN. Before L4B the next run looked at its own batch only, and
    this one was never typed -- then refused for ever by apply_batch."""
    assert _run(store, "a", 3) is None
    store.fail_validate = {"b"}
    assert _run(store, "b", 2) == "validation"
    store.fail_validate = set()
    assert _run(store, "c", 1) is None
    assert store.typed_order == ["a", "b", "c"]
    assert store.waiting() == []
    assert store.scores == 6


def test_a_batch_whose_typing_failed_is_caught_up_in_order(store):
    _run(store, "a", 1)
    store.fail_type = {"b"}
    assert _run(store, "b", 1) == "typage"
    assert _run(store, "c", 1) == "typage"      # c waits behind b, red again
    assert store.typed_order == ["a"]
    store.fail_type = set()
    assert _run(store, "d", 1) is None
    assert store.typed_order == ["a", "b", "c", "d"]
    assert store.waiting() == []


def test_the_typing_stops_at_the_first_failure_and_keeps_what_it_did(store):
    """b fails; c and d, after it, are not attempted -- typing them would put
    their features before b's history."""
    for batch in ("a", "b", "c"):
        store.record_received(None, batch, 1)
        store.validated.add(batch)
    store.fail_type = {"b"}
    assert _run(store, "d", 1) == "typage"
    assert store.typed_order == ["a"]
    # a waits for its SCORE: a red typing stops the run before score_batch,
    # as Airflow marks a downstream task upstream_failed. The next run scores it.
    assert store.waiting() == ["a", "b", "c", "d"]


# --- the incident of 17 December ----------------------------------------------

def test_a_registry_down_no_longer_holds_the_typing(store):
    """The full disk: MLflow answered 500 for an hour and a half. The batches
    are typed meanwhile, and the first run after its return scores them all,
    with no Clear by hand."""
    store.registry_down = True
    for minute in range(6):
        assert _run(store, "m%d" % minute, 2) == "scoring"
    assert store.typed_order == ["m%d" % i for i in range(6)]
    assert store.scores == 0
    assert len(store.waiting()) == 6
    store.registry_down = False
    assert _run(store, "m6", 1) is None
    assert store.scores == 13 and store.waiting() == []


# --- the cap, the empty answer, the operator ----------------------------------

def test_the_cap_cuts_a_backlog_into_runs_and_always_offers_the_first(store):
    """Lines before each batch: a batch larger than the cap goes alone rather
    than waiting for ever. The run's own batch beyond the cap is validated
    (its counters close the run) but waits its turn to be typed."""
    store.fail_validate = {"a", "b", "c"}
    for batch, n in (("a", 5), ("b", 5), ("c", 5)):
        _run(store, batch, n, cap=4)
    store.fail_validate = set()
    assert _run(store, "d", 1, cap=4) is None
    assert store.typed_order == ["a"]              # a alone: 5 lines > 4
    assert "d" in store.validated                  # its counters are known
    assert _run(store, "e", 1, cap=4) is None
    assert store.typed_order == ["a", "b"]
    for batch in ("f", "g", "h"):
        _run(store, batch, 0, cap=4)               # empty answers
    assert store.typed_order == ["a", "b", "c", "d", "e"]
    assert store.waiting() == []


def test_an_empty_answer_queues_nothing(store):
    assert _run(store, "a", 0) is None
    assert store.batches == {} and store.typed_order == []


def test_a_batch_set_aside_lets_the_queue_go_on(store):
    """The way out of a batch that fails at every run (fd-manager set-aside)."""
    _run(store, "a", 1)
    store.fail_type = {"b"}
    for batch in ("b", "c", "d"):
        assert _run(store, batch, 1) == "typage"
    store.batches["b"]["skipped"] = "motif"        # the operator's act
    assert _run(store, "e", 1) is None
    assert store.typed_order == ["a", "c", "d", "e"]
    assert store.waiting() == []
    assert "b" not in store.typed_order


def test_a_batch_is_never_typed_twice(store):
    """A re-run of the same minute (a Clear) finds it typed and leaves it."""
    _run(store, "a", 2)
    assert _run(store, "a", 2) is None
    assert store.typed_order == ["a"] and store.scores == 2
