"""The shape of the watch DAG, read from its source (B32-L3).

Block: B3.
Lot: B32-L3.
Competency: B32-C4, B32-C5.
Covers: B32-EC4-03, B32-EC4-06.

Airflow is not installed in the authoring environment, so this reads the file,
as tests/test_dag_ingest.py does. What it holds: the controls run outside the
DAG they watch, at the declared cadence, a red control does not fail the run,
and a broken channel does.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

from fraud import config, health

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "airflow" / "dags" / "dag_watch.py"
MANAGER = ROOT / "fd-manager.ps1"


def _body() -> str:
    return SOURCE.read_text(encoding="utf-8")


def _tasks() -> list[str]:
    names = []
    for node in ast.walk(ast.parse(_body())):
        if isinstance(node, ast.FunctionDef):
            for decorator in node.decorator_list:
                target = decorator.func if isinstance(decorator, ast.Call) \
                    else decorator
                if getattr(target, "id", None) == "task":
                    names.append(node.name)
    return names


def _task(name: str) -> ast.FunctionDef:
    for node in ast.walk(ast.parse(_body())):
        if isinstance(node, ast.FunctionDef) and node.name == name:
            return node
    raise AssertionError("aucune tache %s dans %s" % (name, SOURCE))


def _dag_keywords() -> dict:
    for node in ast.walk(ast.parse(_body())):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "dag":
            out = {}
            for keyword in node.keywords:
                try:
                    out[keyword.arg] = ast.literal_eval(keyword.value)
                except ValueError:
                    out[keyword.arg] = "<expression>"
            return out
    raise AssertionError("aucun appel a @dag dans %s" % SOURCE)


def _calls(node) -> set:
    return {ast.unparse(inner.func) for inner in ast.walk(node)
            if isinstance(inner, ast.Call)}


def test_the_tasks_are_stage_3c_of_diagram_3_3():
    # signal_alive (18 December 2026): the watcher's sign of life, after them.
    assert sorted(_tasks()) == ["check", "raise_and_notify_ops", "signal_alive"]


def test_the_cadence_is_the_declared_one():
    assert _dag_keywords()["schedule"] == config.load().ops_schedule


def test_the_cadence_announces_an_outage_within_the_freshness_limit():
    """Every N minutes against a limit of L: an outage is announced at most
    L + N minutes after the last success. N must stay under L, or the
    cadence and not the limit would set the delay."""
    settings = config.load()
    every = re.fullmatch(r"\*/(\d+) \* \* \* \*", settings.ops_schedule)
    assert every, settings.ops_schedule
    assert int(every.group(1)) < settings.ops_freshness_minutes


def test_one_run_at_a_time_never_backfilled_and_cut_off():
    keywords = _dag_keywords()
    assert keywords["max_active_runs"] == 1
    assert keywords["catchup"] is False
    assert "dagrun_timeout" in keywords


def test_it_watches_dag_ingest_and_not_itself():
    """dag_id is the DAG WATCHED; a check over dag_watch's own runs would
    find no fd_pipeline_runs row and announce a pipeline that never ran."""
    called = _calls(_task("check"))
    assert "health.check" in called
    assert "health.WATCHED_DAG" in ast.unparse(_task("check"))
    assert health.WATCHED_DAG == "dag_ingest"


def test_a_red_control_does_not_fail_the_run():
    assert not [node for node in ast.walk(_task("check"))
                if isinstance(node, ast.Raise)]


def test_a_broken_operations_channel_shows_as_a_red_task():
    """The last warning available when the channel for warning is broken. The
    state is not recorded either, so the next run retries."""
    task = _task("raise_and_notify_ops")
    assert "health.notify_ops" in _calls(task)
    assert "sent['failed']" in ast.unparse(task)
    assert [node for node in ast.walk(task) if isinstance(node, ast.Raise)]


def test_the_controls_feed_the_channel():
    assert "raise_and_notify_ops(check())" in _body()


def test_it_writes_no_verdict_and_reads_no_model():
    """A watch reads the journal and writes fd_ops_state: nothing else."""
    imports = re.findall(r"from fraud import ([a-z_, ]+)", _body())
    modules = {name.strip() for line in imports for name in line.split(",")}
    assert modules <= {"config", "db", "health"}


def test_the_manager_starts_and_stops_it_with_the_ingestion():
    """Active over an empty journal it would announce, rightly, a pipeline
    that never succeeded: it follows dag_ingest, both ways."""
    manager = MANAGER.read_text(encoding="utf-8")
    assert "$watchId = 'dag_watch'" in manager
    assert re.search(r"dags unpause \$watchId", manager)
    assert re.search(r"dags pause \$watchId", manager)


def test_the_dag_declares_the_lot_and_the_competencies():
    head = _body()[:400]
    assert "Lot: B32-L3." in head
    assert "Competency: B32-C3, B32-C4." in head
