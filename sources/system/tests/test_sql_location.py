"""Where the SQL is: the business queries under sql/, the rest declared here.

Block: B3.
Lot: B3-L0.
Competency: B32-C2, B32-C4.
Covers: B32-EC2-02, B32-EC2-08.

A query that decides something -- a guard, a report, a feature -- is a file of
sql/, where it can be read, compared and run by hand. The simple reads and
writes of one table stay in the module that owns them. The list below says
which: a query added to fraud/ fails here until it is moved or declared.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from fraud import guard

ROOT = Path(__file__).resolve().parents[1]

STATEMENT = re.compile(
    r"\s*(SELECT|WITH|INSERT\s+INTO|UPDATE|DELETE\s+FROM|COPY|CREATE|TRUNCATE|"
    r"SET\s+ROLE)\s+[\w%(*]")

# module: the functions, or the constants, that hold a query.
IN_THE_CODE = {
    # The queue: one insert per batch.
    "backlog": {"_RECEIVED"},
    # Refuses a superuser before anything is read.
    "dashboard": {"assert_identity"},
    # Identifiers built by the code: a file cannot carry them as parameters.
    "db": {"connect", "staging_table", "table_counts"},
    # The clock of the server.
    "health": {"rolling_window"},
    "quarantine": {"_INSERT"},
    # COPY and server-side cursors.
    "raw": {"batch_size", "write_batch", "read_batch_sample", "read_batch"},
    # The journal of the runs: every write goes through this module.
    "runs": {"start", "set_batch", "record_counts", "finish", "abandon",
             "assert_digests", "_merge", "_set_nested", "backfill_batch"},
    # COPY into a staging table, then INSERT ... ON CONFLICT.
    "transform": {"load_transactions"},
    "truth": {"load_ground_truth"},
}


def _queries(source: str) -> set[str]:
    """The top-level names of a module that hold a SQL statement."""
    found = set()
    for top in ast.parse(source).body:
        holders = [node for node in ast.walk(top)
                   if isinstance(node, (ast.FunctionDef, ast.ClassDef))]
        docstrings = {id(node.body[0].value) for node in holders
                      if isinstance(node.body[0], ast.Expr)}
        for node in ast.walk(top):
            if (isinstance(node, ast.Constant) and isinstance(node.value, str)
                    and id(node) not in docstrings
                    and STATEMENT.match(node.value)):
                found.add(getattr(top, "name", None)
                          or ast.unparse(getattr(top, "targets", [top])[0]))
    return found


def test_the_queries_left_in_the_code_are_the_declared_ones():
    found = {}
    for path in sorted((ROOT / "fraud").glob("*.py")):
        names = _queries(path.read_text(encoding="utf-8"))
        if names:
            found[path.stem] = names
    assert found == IN_THE_CODE


def test_a_query_added_to_the_code_is_seen():
    source = ('def f(cur):\n    """SELECT nothing FROM here."""\n'
              '    cur.execute("SELECT count(*) "\n                "FROM t")\n')
    assert _queries(source) == {"f"}
    assert _queries('Q = """\nINSERT INTO t VALUES (1)\n"""\n') == {"Q"}
    assert _queries('def f():\n    """SELECT is only named here."""\n') == set()


@pytest.mark.parametrize("relative, parameters", [
    ("guard/ingestion_runs.sql", set()),
    ("guard/window_rows.sql", {"window_start", "window_end"}),
    ("guard/window_labels.sql", {"window_start", "window_end", "known_until"}),
    ("quarantine/breakdown.sql", {"batch_id"}),
    ("datasets/find.sql", {"recipe_digest"}),
    ("datasets/register.sql", {
        "recipe_digest", "family", "version", "cut_off", "features",
        "split_rule", "schema_version", "train_path", "test_path", "n_train",
        "n_test", "n_train_pos", "n_test_pos", "base_rate_train",
        "base_rate_test"}),
])
def test_each_moved_query_names_its_parameters(relative, parameters):
    text = (ROOT / "sql" / relative).read_text(encoding="utf-8")
    assert set(re.findall(r"%\((\w+)\)s", text)) == parameters


class _Conn:
    """Answers each file with the rows given, and keeps the parameters."""

    def __init__(self, answers):
        self.answers, self.seen = answers, {}

    def query_file(self, conn, relative, **params):
        self.seen[relative] = params
        return self.answers[relative]


def test_the_guard_reads_the_verdicts_up_to_the_earlier_bound(monkeypatch):
    import datetime as dt

    from fraud import db

    day = dt.datetime(2020, 6, 1, tzinfo=dt.timezone.utc)
    horizon = day + dt.timedelta(days=20)
    fake = _Conn({"guard/ingestion_runs.sql": [(3, 2, 1, day, None)],
                  "guard/window_rows.sql": [(10,)], "guard/window_labels.sql": [(8, 2)]})
    monkeypatch.setattr(db, "query_file", fake.query_file)
    report = guard._inspect_window(None, day, horizon,
                                  day + dt.timedelta(days=200), horizon)
    assert fake.seen["guard/window_labels.sql"]["known_until"] == horizon
    assert (report.runs_total, report.runs_success, report.runs_failed,
            report.rows_in_window, report.labelled_rows,
            report.labelled_positives) == (3, 2, 1, 10, 8, 2)
