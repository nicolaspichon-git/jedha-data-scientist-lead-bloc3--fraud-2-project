"""Static guards on the progress table of the stream batches (B32-L4B, step 1).

Block: B32.
Lot: B32-L4B.
Competency: B32-C2, B32-C4, B32-C5.
Covers: B32-EC4-03, B32-EC5-04.

What the table promises, read in the files that make it. The behaviour itself
-- six stream batches covering every case, the historical batch beside them,
the backfill played twice -- was checked against PostgreSQL 16 when the files
were written (17 December 2026); these tests keep the properties that check
relied on from drifting.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DDL = (ROOT / "sql" / "ddl" / "095_stream_batches.sql").read_text(encoding="utf-8")
BACKFILL = (ROOT / "sql" / "maintenance" / "070_backfill_stream_batches.sql"
            ).read_text(encoding="utf-8")
SCRIPT = (ROOT / "fd-manager.ps1").read_text(encoding="ascii")
STREAM = (ROOT / "fraud" / "stream.py").read_text(encoding="utf-8")
QUEUE_SQL = ROOT / "sql" / "stream"
HEALTH = (ROOT / "sql" / "checks" / "pipeline_health.sql").read_text(encoding="utf-8")


def _code(sql: str) -> str:
    """The SQL without its comments, so a word in a comment proves nothing."""
    return "\n".join(line.split("--", 1)[0] for line in sql.splitlines())


def test_the_table_comes_after_the_roles_and_before_the_dashboard():
    """init applies sql/ddl in name order. The table needs the roles it grants
    to (060); the dashboard's role (140) grants SELECT on it, so the table must
    exist by then -- on a fresh database as on the managed one."""
    names = sorted(p.name for p in (ROOT / "sql" / "ddl").glob("*.sql"))
    here = names.index("095_stream_batches.sql")
    assert names.index("060_roles_grants.sql") < here
    assert here < names.index("140_dashboard_role.sql")


def test_a_skipped_batch_always_says_why():
    code = _code(DDL)
    assert "CHECK ((skipped_at IS NULL) = (skip_reason IS NULL))" in code
    assert "btrim(skip_reason) <> ''" in code


def test_a_batch_is_scored_only_once_typed():
    assert "CHECK (scored_at IS NULL OR typed_at IS NOT NULL)" in _code(DDL)


def test_the_ingesting_role_moves_progress_forward_and_nothing_else():
    """It inserts the row and sets typed_at and scored_at. Setting a batch
    aside is the operator's act: no grant on skipped_at, skip_reason or
    received_at, and no DELETE."""
    code = _code(DDL)
    grants = re.findall(r"GRANT\s+(.+?)\s+ON\s+fd_stream_batches\s+TO\s+fd_ingest",
                        code, re.S)
    assert grants, "fd_ingest must be granted something on fd_stream_batches"
    joined = " ".join(grants)
    assert "UPDATE (typed_at, scored_at)" in joined
    for column in ("skipped_at", "skip_reason", "received_at", "n_lines"):
        assert column not in joined
    assert not re.search(r"\bDELETE\b", joined)
    assert "REVOKE DELETE, TRUNCATE ON fd_stream_batches FROM fd_ingest" in code


def test_the_queue_is_indexed_on_what_is_waiting_only():
    code = _code(DDL)
    assert re.search(r"fd_stream_batches_to_type_idx\s+ON fd_stream_batches "
                     r"\(received_at\)\s+WHERE typed_at IS NULL AND "
                     r"skipped_at IS NULL", code)


def test_the_backfill_reads_the_streams_source_and_no_other():
    """The historical batch is typed and never scored by design: read by the
    backfill, it would wait for a score forever."""
    source = re.search(r'^SOURCE = "([^"]+)"', STREAM, re.M).group(1)
    code = _code(BACKFILL)
    assert "WHERE source = '%s'" % source in code
    assert code.count("source =") == 1


def test_the_backfill_is_replayable_and_never_moves_backwards():
    code = _code(BACKFILL)
    assert "ON CONFLICT (batch_id) DO NOTHING" in code
    assert not re.search(r"SET\s+(typed_at|scored_at|received_at)\s*=\s*NULL",
                         code)
    # Every stage is written only where it is still empty.
    assert "AND b.typed_at IS NULL" in code
    assert "AND b.scored_at IS NULL" in code
    assert "AND b.skipped_at IS NULL" in code


def test_only_an_orphan_older_than_the_latest_typed_batch_is_set_aside():
    """A batch received after the latest typed one is genuinely waiting: the
    new queue types it. Setting it aside would drop transactions."""
    code = _code(BACKFILL)
    block = code[code.index("SET skipped_at"):]
    assert "WHERE b.typed_at IS NULL" in block
    assert ("b.received_at < (SELECT max(received_at) FROM fd_stream_batches"
            in block)
    assert "WHERE typed_at IS NOT NULL" in block


def test_init_applies_the_backfill_after_the_ddl():
    ddl_loop = SCRIPT.index("Get-ChildItem 'sql/ddl/*.sql'")
    backfill = SCRIPT.index("/work/sql/maintenance/070_backfill_stream_batches.sql")
    previous = SCRIPT.index("/work/sql/maintenance/060_relative_storage_paths.sql")
    assert ddl_loop < previous < backfill



def test_the_dashboard_reads_it_for_the_volume_invariant():
    """Granted in 140 with the other tables of its pages; the acceptance of
    B3-S6 lists it among the readable tables."""
    role = _code((ROOT / "sql" / "ddl" / "140_dashboard_role.sql").read_text(
        encoding="utf-8"))
    whole = re.search(r"GRANT\s+SELECT\s+ON\s+(.+?)\s+TO\s+fd_dashboard", role,
                      re.S).group(1)
    assert "fd_stream_batches" in {t.strip() for t in whole.split(",")}
    acceptance = (ROOT / "sql" / "checks" / "s6_acceptance.sql").read_text(
        encoding="utf-8")
    assert "fd_scores, fd_stream_batches, fd_transactions" in acceptance


def test_a_batch_still_waiting_does_not_break_the_volume_invariant():
    """Not typed YET is a delay, reported by its age; a batch set aside is
    still counted, its lines stored nowhere."""
    code = _code(HEALTH)
    assert "WHERE w.batch_id = r.batch_id" in code
    # The NOT EXISTS of the invariant, not the queue's CTE above it.
    clause = code[code.index("WHERE w.batch_id = r.batch_id"):]
    clause = clause[:clause.index(")")]
    assert "w.typed_at IS NULL" in clause and "w.skipped_at IS NULL" in clause


# --- the queries of the queue (fraud/backlog.py) ------------------------------

def _queue_query(name: str) -> str:
    return _code((QUEUE_SQL / name).read_text(encoding="utf-8"))


def test_the_typing_queue_is_read_oldest_first_and_never_offers_a_set_aside_batch():
    code = _queue_query("batches_to_type.sql")
    assert "WHERE typed_at IS NULL" in code and "AND skipped_at IS NULL" in code
    assert code.rstrip().endswith("ORDER BY received_at, batch_id;")


def test_the_cap_always_offers_the_first_batch():
    """It counts the lines before each batch: a batch larger than the cap is
    offered alone rather than held for ever."""
    for name in ("batches_to_type.sql", "batches_to_score.sql"):
        code = _queue_query(name)
        assert "AND 1 PRECEDING), 0)" in code, name
        assert "WHERE lines_before < %(max_rows)s" in code, name


def test_the_scoring_queue_holds_typed_batches_only():
    code = _queue_query("batches_to_score.sql")
    for clause in ("typed_at IS NOT NULL", "scored_at IS NULL",
                   "skipped_at IS NULL"):
        assert clause in code, clause


def test_nothing_to_score_is_read_from_the_data_and_not_from_a_counter():
    code = _queue_query("batch_typed.sql")
    assert "WHEN EXISTS (SELECT 1 FROM fd_transactions t" in code
    assert "AND b.typed_at IS NULL" in code


def test_a_batch_is_scored_only_when_none_of_its_transactions_lacks_a_score():
    code = _queue_query("batch_scored.sql")
    assert "AND NOT EXISTS (SELECT 1 FROM fd_scores s" in code


# --- drain: in order, one commit per batch, stop at the first failure ---------

class _Conn:
    def __init__(self):
        self.log = []

    def commit(self):
        self.log.append("commit")

    def rollback(self):
        self.log.append("rollback")


def test_drain_commits_each_batch_in_order_and_stops_at_the_first_failure():
    from fraud import backlog

    conn, seen = _Conn(), []

    def step(batch):
        seen.append(batch)
        if batch == "b2":
            raise ValueError("refused")
        return batch.upper()

    drained = backlog.drain(["b1", "b2", "b3"], step, conn)
    assert seen == ["b1", "b2"]                   # b3 never attempted
    assert drained.done == ["b1"] and drained.results == {"b1": "B1"}
    assert drained.failed == "b2"
    assert conn.log == ["commit", "rollback"]


def test_a_failed_drain_raises_and_names_the_batch():
    import pytest

    from fraud import backlog

    drained = backlog.drain(["b1"], lambda b: 1 / 0, _Conn())
    with pytest.raises(RuntimeError, match="typage : le lot b1 a echoue") as info:
        drained.raise_if_failed("typage")
    assert isinstance(info.value.__cause__, ZeroDivisionError)


def test_a_drain_with_nothing_to_do_does_nothing():
    from fraud import backlog

    conn = _Conn()
    drained = backlog.drain([], lambda b: 1 / 0, conn)
    drained.raise_if_failed("scoring")            # no failure, no raise
    assert drained.done == [] and conn.log == []


def test_an_empty_answer_is_not_queued():
    from fraud import backlog

    class _Refusing:
        def cursor(self):
            raise AssertionError("nothing must be written for an empty batch")

    backlog.record_received(_Refusing(), "b", 0)


def test_a_batch_typed_twice_is_refused(monkeypatch):
    """Exactly one row: absent from the queue, or typed already, would mean two
    runs processing the same batch."""
    import pytest

    from fraud import backlog, db

    monkeypatch.setattr(db, "execute_file", lambda conn, path, **kw: 0)
    with pytest.raises(RuntimeError, match="deja type"):
        backlog.mark_typed(object(), "b")


# --- setting a batch aside: the operator's act (step 4) -----------------------

def _state(**over):
    from fraud import backlog

    base = dict(batch_id="b", received_at="2026-12-17 14:09", n_lines=4,
                typed_at=None, scored_at=None, skipped_at=None,
                skip_reason=None, at_head=True)
    base.update(over)
    return backlog.BatchState(**base)


REASON = "payload illisible, voir incident du 22/12"


def test_a_waiting_batch_with_a_reason_may_be_set_aside():
    from fraud import backlog

    assert backlog.refusal(_state(), REASON) is None
    assert backlog.refusal(_state(typed_at="t"), REASON) is None   # to score


def test_what_is_not_waiting_is_refused():
    from fraud import backlog

    assert "pas dans la file" in backlog.refusal(None, REASON)
    assert "deja ecarte" in backlog.refusal(
        _state(skipped_at="t", skip_reason="x"), REASON)
    assert "traite" in backlog.refusal(_state(typed_at="t", scored_at="t"),
                                       REASON)


def test_the_reason_is_one_readable_line():
    from fraud import backlog

    assert "obligatoire" in backlog.refusal(_state(), "")
    assert "obligatoire" in backlog.refusal(_state(), "   bug   ")
    assert "une ligne" in backlog.refusal(_state(), REASON + "\nsuite")
    assert "au plus" in backlog.refusal(_state(), "x" * 201)


def test_the_operator_sees_whether_the_batch_holds_the_queue():
    from fraud import backlog

    assert "chaque execution s'arrete" in backlog.render_state(_state())
    assert "plus ancien attend" in backlog.render_state(_state(at_head=False))


def test_the_message_is_counts_and_the_reason_and_nothing_else():
    """It goes through payload_of(), which refuses a fact that is not a
    number: the reason travels in the detail, the lines as a count."""
    import yaml

    from fraud import backlog, config, health

    FORBIDDEN = config._forbidden_fields(yaml.safe_load(
        config.governance_path().read_text(encoding="utf-8"))["personal_data"])
    detail, facts = backlog.set_aside_signal(_state(), REASON)
    assert facts == {"lines_set_aside": 4}
    assert REASON in detail and "a typer" in detail
    payload = health.payload_of(
        health.Transition("backlog", health.ALERT, detail),
        {"run_id": None, "dag_id": health.WATCHED_DAG, "window_minutes": None,
         "facts": facts}, FORBIDDEN)
    assert payload["became"] == health.ALERT


def test_setting_aside_needs_the_owner_and_exactly_one_row():
    """The row changed between the decision and the act: nothing written."""
    import pytest

    from fraud import backlog, db

    code = _queue_query("batch_set_aside.sql")
    assert "AND skipped_at IS NULL" in code and "AND scored_at IS NULL" in code
    tool = (ROOT / "tools" / "set_aside_batch.py").read_text(encoding="utf-8")
    assert "db.connect(None, settings)" in tool
    # Recorded, THEN told: a channel that fails must not undo the decision.
    assert tool.index("backlog.set_aside(conn") < tool.index("channel_of(")
    assert tool.index("channel_of(") < tool.index("health.journal(")

    saved = db.execute_file
    db.execute_file = lambda conn, path, **kw: 0
    try:
        with pytest.raises(RuntimeError, match="change d'etat"):
            backlog.set_aside(object(), "b", REASON)
    finally:
        db.execute_file = saved


def test_fd_manager_confirms_with_apply_and_passes_the_reason_as_one_value():
    script = (ROOT / "fd-manager.ps1").read_text(encoding="ascii")
    task = script[script.index("    'set-aside' {"):script.index("    'replay' {")]
    assert '"--reason=$Reason"' in task
    assert "if ($Apply) { $toolArgs += '--apply' }" in task
    assert "Invoke-Compose @toolArgs" in task
    assert "-notmatch '^[0-9a-fA-F]{8}-" in task
