"""A run is (dag_id, run_id), never run_id alone (B32-L3, 21 December 2026).

Block: B32.
Lot: B32-L3.
Competency: B32-C4, B32-C5.
Covers: B32-EC4-03, B32-EC5-04.

THE DEFECT. Airflow's run_id is unique within its DAG only, and it is built
from the logical date: scheduled__2026-12-16T05:00:00+00:00 names a run of
dag_ingest AND a run of dag_daily. Keyed on run_id alone, fd_pipeline_runs let
dag_daily open and close dag_ingest's row of 05:00 every morning -- no dag_daily
row from the 16th on, a 24-hour duration on one dag_ingest run a day -- and the
purge of the 27th would have done the same. Found by the durations of the
operations page.

What is held here: the key of the journal, every statement of fraud/runs.py,
every call that writes the journal, the batch identifier, and the three tables
that keep a run as a reference.
"""
from __future__ import annotations

import ast
import inspect
import re
from pathlib import Path

import pytest

from fraud import raw, runs

ROOT = Path(__file__).resolve().parents[1]


def _code(relative: str) -> str:
    text = (ROOT / relative).read_text(encoding="utf-8")
    return "\n".join(line.split("--")[0] for line in text.splitlines())


# --- the journal ------------------------------------------------------------------

def test_the_journal_is_keyed_on_the_pair_for_a_fresh_and_an_existing_base():
    ddl = _code("sql/ddl/050_pipeline_runs.sql")
    assert ddl.count("PRIMARY KEY (dag_id, run_id)") == 2
    assert "run_id     text        PRIMARY KEY" not in ddl
    assert "array_length(conkey, 1)" in ddl, "replayable: changed once only"


def test_no_statement_of_the_journal_names_a_run_without_its_dag():
    source = inspect.getsource(runs)
    assert "ON CONFLICT (run_id)" not in source
    assert "ON CONFLICT (dag_id, run_id)" in source
    for where in re.findall(r"WHERE ([^\"]*run_id = %s)", source):
        assert "dag_id = %s AND run_id = %s" in where, where


WRITERS = ("set_batch", "record_counts", "finish", "abandon",
           "record_batch_digest", "record_store_digests", "mark_purging",
           "mark_purged")


@pytest.mark.parametrize("name", WRITERS)
def test_every_writer_takes_the_dag_as_a_keyword_it_cannot_skip(name):
    """A keyword, so that it can never be swapped with run_id, both strings."""
    parameter = inspect.signature(getattr(runs, name)).parameters["dag_id"]
    assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
    assert parameter.default is inspect.Parameter.empty


def _journal_calls():
    for directory in ("airflow", "tools", "fraud"):
        for path in sorted((ROOT / directory).rglob("*.py")):
            if path.name == "runs.py":
                continue
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if (isinstance(node, ast.Call)
                        and isinstance(node.func, ast.Attribute)
                        and isinstance(node.func.value, ast.Name)
                        and node.func.value.id == "runs"
                        and node.func.attr in WRITERS):
                    yield path, node


def test_every_call_that_writes_the_journal_names_its_dag():
    calls = list(_journal_calls())
    assert len(calls) >= 15, "the scan must see the DAGs and the tools"
    missing = ["%s:%d runs.%s" % (p.relative_to(ROOT), n.lineno, n.func.attr)
               for p, n in calls
               if "dag_id" not in {k.arg for k in n.keywords}]
    assert not missing, missing


class _Conn:
    def __init__(self):
        self.executed = []

    def cursor(self):
        conn = self

        class Cursor:
            rowcount = 1
            def __enter__(self): return self
            def __exit__(self, *exc): return False
            def execute(self, sql, params=None): conn.executed.append((sql, params))
        return Cursor()


def test_two_dags_with_one_run_id_close_two_rows():
    """The morning of the 17th, replayed: dag_daily closes its own run, and the
    statement can only match dag_daily's row."""
    conn = _Conn()
    run = "scheduled__2026-12-16T05:00:00+00:00"
    runs.finish(conn, run, runs.SUCCESS, dag_id="dag_daily")
    sql, params = conn.executed[0]
    assert "WHERE dag_id = %s AND run_id = %s" in sql
    assert params[-2:] == ("dag_daily", run)


# --- the batch, and the runs kept as references ------------------------------------

def test_the_batch_is_derived_from_the_pair():
    run = "scheduled__2026-12-16T05:00:00+00:00"
    assert raw.batch_id_for(run, dag_id="dag_ingest") != \
        raw.batch_id_for(run, dag_id="dag_load_history")


@pytest.mark.parametrize("ddl, table", [
    ("sql/ddl/100_ops_state.sql", "fd_ops_state"),
    ("sql/ddl/130_purges.sql", "fd_purges"),
])
def test_a_table_that_keeps_a_run_keeps_its_dag(ddl, table):
    code = _code(ddl)
    assert "ALTER TABLE %s ADD COLUMN IF NOT EXISTS dag_id text" % table in code
    assert "UPDATE %s" % table in code, "the rows already there are filled"


def test_the_operations_journal_separates_the_run_from_the_dag_watched():
    code = _code("sql/ddl/135_ops_notifications.sql")
    assert "ADD COLUMN IF NOT EXISTS watched_dag text" in code
    assert "SET watched_dag = dag_id" in code
    assert "WHERE watched_dag IS NULL" in code, "replayable: once"
    insert = _code("sql/ops/journal_notification.sql")
    assert "%(watched_dag)s" in insert and "%(dag_id)s" in insert


def test_the_state_and_the_purge_journal_are_written_with_the_dag():
    assert "%(dag_id)s" in _code("sql/ops/record_state.sql")
    assert "%(dag_id)s" in _code("sql/purge/record_purge.sql")
