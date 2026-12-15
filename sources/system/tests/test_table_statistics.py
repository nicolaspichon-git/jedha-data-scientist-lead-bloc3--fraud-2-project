"""Planner statistics that follow the stream (sql/ddl/160_table_statistics.sql).

Block: B32.
Lot: B32-L4.
Competency: B32-C5.
Covers: B32-EC1-06.

THE DEFECT OF 15 DECEMBER 2026: with the default share of 10 %, the tables
holding 1.3 million historical rows were not re-analysed for weeks, the planner
kept describing a table with one batch, and s3_acceptance.sql went from 4.5 s
to 4 min 56 s.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DDL = ROOT / "sql" / "ddl" / "160_table_statistics.sql"

# The tables that start with the historical load and then grow by the stream.
GROWING = ("fd_raw_events", "fd_transactions", "fd_ground_truth", "fd_scores")


def _code() -> str:
    return "\n".join(line for line in DDL.read_text(encoding="utf-8").splitlines()
                     if not line.lstrip().startswith("--"))


def _settings() -> dict:
    out = {}
    for table, body in re.findall(r"ALTER TABLE\s+(\w+)\s+SET\s*\(([^)]*)\)",
                                  _code(), re.IGNORECASE):
        out[table] = dict((k.strip(), v.strip()) for k, v in
                          (pair.split("=") for pair in body.split(",")))
    return out


@pytest.mark.parametrize("table", GROWING)
def test_each_growing_table_is_reanalysed_on_an_absolute_threshold(table):
    """A share of 1.3 million rows is a month of stream: the threshold must not
    depend on the size of the historical load."""
    settings = _settings()[table]
    assert settings["autovacuum_analyze_scale_factor"] == "0"
    assert int(settings["autovacuum_analyze_threshold"]) <= 10000


def test_the_file_runs_after_the_tables_exist():
    """init applies sql/ddl/ in name order: 160 must come after every CREATE
    TABLE it alters."""
    ddl = sorted(p.name for p in (ROOT / "sql" / "ddl").glob("*.sql"))
    assert ddl[-1] == DDL.name or ddl.index(DDL.name) > ddl.index("080_scores.sql")


def test_init_applies_every_ddl_file():
    """No list to keep in step: init globs the directory."""
    manager = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8")
    assert "Get-ChildItem 'sql/ddl/*.sql' | Sort-Object Name" in manager


def test_no_analyze_on_the_production_path():
    """The option rejected: an ANALYZE in dag_ingest would cost every minute."""
    code = (ROOT / "airflow" / "dags" / "dag_ingest.py").read_text(encoding="utf-8")
    assert not re.search(r"\bANALYZE\s+fd_", code, re.IGNORECASE)
