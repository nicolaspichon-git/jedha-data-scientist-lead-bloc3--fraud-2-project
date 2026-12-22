"""Three databases on one server: airflow, mlflow, and the business one.

Block: B32.
Lot: B32-L2.
Competency: B32-C4.
Covers: B32-EC4-08B.

Airflow's metadata and MLflow's registry each live in a database of their own,
owned by a role of their own (fd_airflow, fd_mlflow), and neither role may open
the business database. Whoever can run a DAG no longer holds owner rights on
the fd_ tables through Airflow's connection string.

These tests read the files that build the separation -- the compose file, the
first-boot script, the DDL that closes CONNECT, fd-manager -- since PostgreSQL
is not in the authoring environment.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
INITDB = ROOT / "sql" / "initdb" / "010_databases.sh"
CONNECT = ROOT / "sql" / "ddl" / "150_database_connect.sql"
MANAGER = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8")


def test_airflow_reaches_its_own_database_as_its_own_role():
    m = re.search(r"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: >-\s*\n\s*(\S+)", COMPOSE)
    assert m, "no SQL_ALCHEMY_CONN"
    assert m.group(1) == "postgresql+psycopg2://fd_airflow:${AIRFLOW_DB_PASSWORD}@postgres/airflow"


def test_mlflow_keeps_its_registry_in_postgres_and_not_in_sqlite():
    m = re.search(r"MLFLOW_BACKEND_STORE_URI: (\S+)", COMPOSE)
    assert m and m.group(1) == \
        "postgresql+psycopg2://fd_mlflow:${MLFLOW_DB_PASSWORD}@postgres/mlflow"
    assert "sqlite" not in "\n".join(line for line in COMPOSE.splitlines()
                                     if not line.lstrip().startswith("#"))
    requirements = (ROOT / "mlflow" / "requirements.txt").read_text(encoding="utf-8")
    assert "psycopg2" in requirements


def test_the_owner_of_the_business_data_is_not_in_airflows_connection():
    """The fd_ owner's credentials reach Airflow's containers for the fraud/
    package -- POSTGRES_USER and POSTGRES_PASSWORD -- but not its metadata
    connection."""
    conn = COMPOSE.split("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN")[1].split("\n")[1]
    assert "POSTGRES_USER" not in conn and "POSTGRES_PASSWORD" not in conn


def test_the_first_boot_script_is_mounted_and_receives_its_two_secrets():
    postgres = COMPOSE.split("\n  postgres:\n")[1].split("\n  airflow-init:\n")[0]
    assert "./sql/initdb:/docker-entrypoint-initdb.d:ro" in postgres
    assert "AIRFLOW_DB_PASSWORD: ${AIRFLOW_DB_PASSWORD}" in postgres
    assert "MLFLOW_DB_PASSWORD: ${MLFLOW_DB_PASSWORD}" in postgres


def test_the_first_boot_script_has_lf_line_endings():
    """A CRLF copy fails in the container with "bad interpreter: /bin/bash^M",
    and the cluster is initialised WITHOUT the two databases -- for good, since
    the entrypoint never replays that directory."""
    assert b"\r\n" not in INITDB.read_bytes()
    attributes = (ROOT / ".gitattributes").read_text(encoding="utf-8")
    assert re.search(r"^\*\.sh\s+text eol=lf", attributes, re.MULTILINE)


def test_the_first_boot_script_refuses_an_empty_password():
    text = INITDB.read_text(encoding="utf-8")
    assert '-n "${AIRFLOW_DB_PASSWORD:-}"' in text
    assert '-n "${MLFLOW_DB_PASSWORD:-}"' in text
    assert "exit 1" in text


@pytest.mark.parametrize("database, role", [("airflow", "fd_airflow"), ("mlflow", "fd_mlflow")])
def test_each_service_database_is_owned_by_its_role_and_closed_to_others(database, role):
    text = INITDB.read_text(encoding="utf-8")
    assert "format('CREATE DATABASE %%I OWNER %%I', '%s', '%s')" % (database, role) in text
    assert "REVOKE CONNECT ON DATABASE %s" % database in text
    assert re.search(r"ALTER ROLE %s +LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE" % role, text)


def test_the_business_database_is_closed_and_reopened_by_name():
    """150 comes after 140: fd_dashboard must exist when CONNECT is granted to
    it, or the IF EXISTS skips the grant in silence."""
    text = CONNECT.read_text(encoding="utf-8")
    assert "REVOKE CONNECT ON DATABASE %I FROM PUBLIC" in text
    assert "TO fd_dashboard" in text
    for role in ("fd_airflow", "fd_mlflow"):
        assert "FROM %s'" % role in text
    ddl = sorted(p.name for p in (ROOT / "sql" / "ddl").glob("*.sql"))
    assert ddl.index("140_dashboard_role.sql") < ddl.index(CONNECT.name)


@pytest.mark.parametrize("name", ["LOCAL_PG_PASSWORD", "AIRFLOW_DB_PASSWORD", "MLFLOW_DB_PASSWORD"])
def test_each_secret_is_declared_generated_and_required(name):
    example = (ROOT / ".env-example").read_text(encoding="utf-8")
    assert re.search(r"^%s=$" % name, example, re.MULTILINE), ".env-example"
    setup = MANAGER[MANAGER.index("    'setup' {"):MANAGER.index("    'pepper' {")]
    assert name in setup, "setup"
    assert_env = MANAGER[MANAGER.index("function Assert-Env"):MANAGER.index("function Assert-Docker")]
    assert name in assert_env, "Assert-Env"


def test_mlflow_reset_recreates_the_registry_database_too():
    """Since the registry left the volume, dropping the volume alone would leave
    experiments pointing at artifacts that no longer exist."""
    branch = MANAGER[MANAGER.index("    'mlflow-reset' {"):MANAGER.index("    'ingest' {")]
    assert "DROP DATABASE IF EXISTS mlflow" in branch
    assert "CREATE DATABASE mlflow OWNER fd_mlflow" in branch


def test_the_local_superuser_is_not_the_owner_of_the_business_data():
    """LOCAL_PG_* administer the stack's server; POSTGRES_* designate the
    business database wherever it is. The owner is never a superuser."""
    postgres = COMPOSE.split("\n  postgres:\n")[1].split("\n  airflow-init:\n")[0]
    assert "POSTGRES_USER: ${LOCAL_PG_USER:-postgres}" in postgres
    assert "POSTGRES_PASSWORD: ${LOCAL_PG_PASSWORD}" in postgres
    assert "POSTGRES_DB: postgres" in postgres
    assert "APP_DB_USER: ${POSTGRES_USER}" in postgres
    assert "-U ${LOCAL_PG_USER:-postgres} -d postgres" in postgres
    example = (ROOT / ".env-example").read_text(encoding="utf-8")
    assert re.search(r"^POSTGRES_USER=fd_owner$", example, re.MULTILINE)
    text = INITDB.read_text(encoding="utf-8")
    assert "NOSUPERUSER CREATEDB CREATEROLE" in text
    assert '"$APP_DB_USER" != "$POSTGRES_USER"' in text
    branch = MANAGER[MANAGER.index("    'mlflow-reset' {"):MANAGER.index("    'ingest' {")]
    assert "-U $LocalPgUser -d postgres" in branch


def test_the_business_database_is_created_at_first_boot_only_when_local():
    text = INITDB.read_text(encoding="utf-8")
    assert '""|postgres) app_local=true' in text
    assert "\\if :app_local" in text


def test_jit_is_off_for_the_roles_that_log_in():
    """21 December 2026: section 3 of the report paid 2.3 s of JIT and LLVM
    loading for a 0.1 s query. Set on the roles that CONNECT -- the owner and
    fd_dashboard -- since a role's settings are never applied on SET ROLE."""
    ddl = ROOT / "sql" / "ddl"
    owner = (ddl / "060_roles_grants.sql").read_text(encoding="utf-8")
    assert "format('ALTER ROLE %I SET jit = off', current_user)" in owner
    assert "ALTER ROLE fd_ingest SET" not in owner
    assert "ALTER ROLE fd_report SET" not in owner
    dashboard = (ddl / "140_dashboard_role.sql").read_text(encoding="utf-8")
    assert "ALTER ROLE fd_dashboard SET jit = off;" in dashboard
