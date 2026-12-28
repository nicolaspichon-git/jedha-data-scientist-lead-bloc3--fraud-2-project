"""MLflow in the cloud: registry on the managed server, artifacts in the bucket.

Block: B32.
Lot: B32-L5I, B32-L5F.
Competency: B32-C5.
Covers: B32-EI2-05.

Read from the sources, like the other tests of a deployment: what is checked
is the shape the day of the cut-over depends on -- a database closed to
everyone but its owner, a copy that refuses to run twice, a tree of artifacts
copied as it is.
"""
from __future__ import annotations

import importlib.util
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _text(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def _code(relative: str) -> str:
    return "\n".join(line for line in _text(relative).splitlines()
                     if not line.lstrip().startswith("--"))


def _push():
    spec = importlib.util.spec_from_file_location(
        "mlflow_artifacts_push", ROOT / "tools" / "mlflow_artifacts_push.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# --- the managed registry (B32-L5F) -----------------------------------------------

def test_the_managed_registry_has_a_database_and_a_role_of_its_own():
    sql = _code("sql/roles/mlflow_managed.sql")
    assert "CREATE ROLE fd_mlflow LOGIN" in sql
    assert "CREATE DATABASE mlflow OWNER fd_mlflow" in sql
    # Outside a transaction block, and only when absent: replayable.
    assert sql.count("\\gexec") == 2
    assert "WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'mlflow')" in sql


def test_the_managed_registry_is_closed_to_everyone_else():
    """A new database grants CONNECT to PUBLIC: fd_dashboard would get in."""
    assert "REVOKE CONNECT, TEMPORARY ON DATABASE mlflow FROM PUBLIC;" in _code(
        "sql/roles/mlflow_managed.sql")


def test_the_owner_gives_the_database_without_inheriting_the_role():
    sql = _code("sql/roles/mlflow_managed.sql")
    assert "SELECT current_user AS owner \\gset" in sql
    assert 'GRANT fd_mlflow TO :"owner" WITH INHERIT FALSE, SET TRUE;' in sql
    # The special specifier is refused by GRANT of a role (16 December).
    assert "TO CURRENT_USER" not in sql


def test_the_password_comes_from_env_as_a_psql_variable():
    sql = _code("sql/roles/mlflow_managed.sql")
    assert "ALTER ROLE fd_mlflow PASSWORD :'mlflow_password';" in sql
    assert not re.search(r"PASSWORD\s+'", sql, re.I)


def test_init_creates_it_only_on_a_managed_server():
    manager = _text("fd-manager.ps1")
    init = manager[manager.index("    'init' {"):]
    init = init[:init.index("\n    '", 10)]
    block = init[init.index("if ($PgRemote) {"):]
    assert "mlflow_managed.sql" in block[:block.index("\n        }")]


# --- the copy of the day (B32-L5I, B32-L5F) ---------------------------------------

def _migrate() -> str:
    manager = _text("fd-manager.ps1")
    start = manager.index("    'mlflow-migrate' {")
    return manager[start:manager.index("\n    '", start + 10)]


def test_the_copy_refuses_a_registry_that_already_has_tables():
    """A second copy would duplicate every row of the registry."""
    block = _migrate()
    assert "to_regclass(''public.experiments'')" in block
    assert block.index("to_regclass(") < block.index("set -o pipefail; pg_dump")


def test_a_failed_dump_fails_the_copy():
    """Without pipefail, psql's exit code would hide pg_dump's."""
    assert "set -o pipefail; pg_dump" in _migrate()


def test_no_password_crosses_a_command_line():
    block = _migrate()
    script = block[block.index("-c 'set -o pipefail"):]
    script = script[:script.index("'\r\n") if "'\r\n" in script else script.index("'\n")]
    assert '"' not in script, "PowerShell eats double quotes on their way out"
    assert "PASSWORD" not in script.replace("PGPASSWORD=$FD_DST_PASSWORD", "")
    assert "-e FD_SRC -e FD_DST_PASSWORD" in block


def test_the_artifacts_are_copied_before_the_registry():
    """Replayable first, once-only second."""
    block = _migrate()
    assert block.index("exec -T mlflow python /opt/tools/mlflow_artifacts_push.py") \
        < block.index("set -o pipefail; pg_dump")


# --- the artifacts (B32-L5I) --------------------------------------------------------

def test_the_tree_of_artifacts_is_kept_as_it_is():
    """Runs record mlflow-artifacts:/<experiment>/<run>/artifacts, relative to
    the destination: a copy of the tree rewrites no row of the registry."""
    push = _push()
    path = push._SOURCE / "1" / "abc" / "artifacts" / "model" / "model.pkl"
    assert push._key_for(path) == "mlflow-artifacts/1/abc/artifacts/model/model.pkl"


@pytest.mark.parametrize("root", ["aia-fraud-2-system", "s3://", "s3://bk/prefix"])
def test_a_root_other_than_a_bucket_is_refused(root):
    with pytest.raises(SystemExit):
        _push()._bucket_of(root)


def test_the_server_can_reach_the_bucket_on_the_day():
    compose = _text("docker-compose.yml")
    mlflow = compose[compose.index("  mlflow:"):compose.index("\n  dashboard:")]
    assert "MLFLOW_S3_ENDPOINT_URL: https://s3.fr-par.scw.cloud" in mlflow
    assert "AWS_ACCESS_KEY_ID: ${AWS_ACCESS_KEY_ID:-}" in mlflow
    assert "AWS_SECRET_ACCESS_KEY: ${AWS_SECRET_ACCESS_KEY:-}" in mlflow
    assert "./tools/mlflow_artifacts_push.py:/opt/tools/mlflow_artifacts_push.py:ro" in mlflow
    # Until the cut-over, the PC's server keeps its artifacts on the volume.
    assert "MLFLOW_ARTIFACT_ROOT: /mlruns/artifacts" in mlflow
