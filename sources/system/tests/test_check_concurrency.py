"""Concurrent executions: the database, not a prior check, prevents the double.

Block: B32.
Lot: B32-L4A.
Competency: B32-C5.
Covers: B32-EC5-04.

The behaviour itself is PostgreSQL's and is shown against the real database by
tools/check_concurrency.py. These tests keep what that demonstration relies on:
the constraints exist where the tool expects them, the tool never commits, and
it reads a held second write as a success and a free one as a failure.
"""
from __future__ import annotations

import contextlib
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))

import check_concurrency as tool  # noqa: E402

TOOL = (ROOT / "tools" / "check_concurrency.py").read_text(encoding="utf-8")


def _code(path: Path) -> str:
    return "\n".join(line.split("--")[0]
                     for line in path.read_text(encoding="utf-8").splitlines())


def test_the_constraints_the_tool_relies_on_exist():
    raw = _code(ROOT / "sql" / "ddl" / "010_raw_events.sql")
    assert "UNIQUE (batch_id, line_no)" in raw
    queue = _code(ROOT / "sql" / "ddl" / "095_stream_batches.sql")
    assert re.search(r"batch_id\s+uuid\s+PRIMARY KEY", queue)


def test_the_tool_never_commits_and_always_rolls_back():
    assert ".commit(" not in TOOL
    assert TOOL.count("second.rollback()") >= 2
    assert TOOL.count("first.rollback()") >= 2
    assert "uuid.uuid4()" in TOOL, "a fresh batch, that nothing else uses"
    assert 'db.connect("fd_ingest"' in TOOL, "the pipeline's own role"


class _Conn:
    """A session: records statements, may refuse the n-th one."""

    def __init__(self, refuse_with=None):
        self.statements, self.rollbacks = [], 0
        self.refuse_with = refuse_with

    def execute(self, statement, params=None):
        self.statements.append(statement)
        if self.refuse_with and statement.startswith("INSERT"):
            raise self.refuse_with

    def rollback(self):
        self.rollbacks += 1

    def commit(self):
        raise AssertionError("the check must never commit")


def test_a_held_second_write_is_a_success_and_both_are_rolled_back():
    import psycopg

    first, second = _Conn(), _Conn(psycopg.errors.LockNotAvailable("waited"))
    held, _ = tool._run_scenario(first, second, tool._SCENARIOS[0][1],
                                 {"batch": "b", "source": "s"}, 1)
    assert held
    assert second.statements[0] == "SET LOCAL lock_timeout = '1s'"
    assert first.rollbacks == 1 and second.rollbacks == 1


def test_a_second_write_that_goes_through_is_a_failure():
    first, second = _Conn(), _Conn()
    held, _ = tool._run_scenario(first, second, tool._SCENARIOS[1][1],
                                 {"batch": "b", "source": "s"}, 1)
    assert not held
    assert first.rollbacks == 1 and second.rollbacks == 1


def test_main_reports_and_rolls_back(monkeypatch, capsys):
    import psycopg
    from fraud import config, db

    sessions = [_Conn(), _Conn(psycopg.errors.LockNotAvailable("waited"))]

    @contextlib.contextmanager
    def connect(role, settings=None):
        assert role == "fd_ingest"
        yield sessions.pop(0)

    monkeypatch.setattr(config, "load", lambda: None)
    monkeypatch.setattr(db, "connect", connect)
    assert tool.main(["--lock-timeout=1"]) == 0
    out = capsys.readouterr().out
    assert out.count("ok      ") == len(tool._SCENARIOS)
    assert "Rien n'a ete enregistre." in out


@pytest.mark.parametrize("label, statement", tool._SCENARIOS)
def test_each_scenario_writes_the_check_batch(label, statement):
    assert "%(batch)s" in statement
