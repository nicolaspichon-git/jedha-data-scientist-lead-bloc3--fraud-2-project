#!/bin/bash
# The databases of this server and their owners, created AT FIRST BOOT.
# Block: B32.
# Lot: B32-L2.
# Competency: B32-C4.
# Covers: B32-EC4-08B.
#
# THIS SERVER IS THE STACK'S OWN, administered by LOCAL_PG_USER (POSTGRES_USER
# inside this container, as the postgres image names it). It always holds two
# service databases -- airflow for Airflow's metadata, mlflow for the registry
# -- each owned by its own role. It holds the BUSINESS database only when that
# one is local (APP_DB_HOST empty or "postgres"); on a managed database
# (Scaleway, B32-L2) it holds nothing of the business data at all.
#
# THE BUSINESS OWNER IS NOT A SUPERUSER, here as on the managed database: a
# role with LOGIN, CREATEROLE and CREATEDB, owner of its database -- exactly
# what Scaleway gives fd_owner. One owner of the same kind on both sides, so
# `init` and the DAGs run the same way locally and in the cloud, and a
# privilege only a superuser has cannot creep in unnoticed.
#
# WHY HERE AND NOT IN sql/ddl. Everything in sql/ddl is replayed by
# `fd-manager init`, which runs AFTER `up`. But airflow-init migrates its
# schema during `up`, and it can only do that if its database already exists.
# /docker-entrypoint-initdb.d runs before the server accepts its first outside
# connection, which is the only hook early enough.
#
# WHY A SHELL SCRIPT AND NOT A .sql. The entrypoint plays a .sql without
# arguments, so a .sql cannot receive a password. This script passes the
# secrets as psql variables, and :'name' makes psql quote them as literals.
#
# RUNS ONCE, AND ONLY ONCE: the entrypoint plays this directory only when the
# data directory is empty. On an already initialised volume it is ignored, and
# the volume has to be dropped (`fd-manager reset`). Replayable all the same --
# the guards below make a second run a no-op.
#
# LF LINE ENDINGS ARE LOAD-BEARING. A CRLF file here fails inside the container
# with "bad interpreter: /bin/bash^M", and the cluster is then initialised
# WITHOUT its databases. git must not convert it (see .gitattributes).
set -euo pipefail

fail() {
    echo "initdb 010_databases.sh : $1" >&2
    echo "  Corrigez .env (.\\fd-manager.ps1 setup), puis supprimez le volume avant de reessayer :" >&2
    echo "  .\\fd-manager.ps1 reset" >&2
    exit 1
}

# Refusing beats a half-built cluster: the volume would already be
# initialised, so this script would never run again. fd-manager's Assert-Env
# refuses earlier, for the same reasons.
[ -n "${AIRFLOW_DB_PASSWORD:-}" ] && [ -n "${MLFLOW_DB_PASSWORD:-}" ] \
    || fail "AIRFLOW_DB_PASSWORD ou MLFLOW_DB_PASSWORD est vide."

case "${APP_DB_HOST:-}" in
    ""|postgres) app_local=true ;;
    *)           app_local=false ;;
esac
if [ "$app_local" = true ]; then
    [ -n "${APP_DB_USER:-}" ] && [ -n "${APP_DB_PASSWORD:-}" ] && [ -n "${APP_DB_NAME:-}" ] \
        || fail "POSTGRES_USER, POSTGRES_PASSWORD ou POSTGRES_DB est vide (base metier locale)."
    # The owner of the business data must not be the server's superuser: the
    # ALTER ROLE below would strip the superuser of its own attribute.
    [ "$APP_DB_USER" != "$POSTGRES_USER" ] \
        || fail "POSTGRES_USER ($APP_DB_USER) doit differer de LOCAL_PG_USER, le superutilisateur du serveur local."
fi

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
     -v airflow_password="$AIRFLOW_DB_PASSWORD" \
     -v mlflow_password="$MLFLOW_DB_PASSWORD" \
     -v app_local="$app_local" \
     -v app_user="${APP_DB_USER:-}" \
     -v app_password="${APP_DB_PASSWORD:-}" \
     -v app_db="${APP_DB_NAME:-}" <<'EOSQL'

-- fd_airflow and fd_mlflow: each the owner of its database, and of nothing else.
--
-- LOGIN, unlike fd_ingest, fd_report and fd_purge: those are group roles the
-- application endorses with SET ROLE while connected as the owner. Airflow's
-- scheduler and the MLflow server connect on their own, from other
-- containers, so they need to log in.
--
-- OWNER of its database rather than a role granted rights on it: since
-- PostgreSQL 15 the public schema belongs to pg_database_owner, whose only
-- implicit member is the database owner. Making the role the owner is
-- therefore what lets `airflow db migrate` and MLflow create their tables.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fd_airflow') THEN
        CREATE ROLE fd_airflow LOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fd_mlflow') THEN
        CREATE ROLE fd_mlflow LOGIN;
    END IF;
END $$;

-- Stated in full on every run, so a change made by hand does not survive.
ALTER ROLE fd_airflow LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
                      NOINHERIT NOREPLICATION NOBYPASSRLS;
ALTER ROLE fd_mlflow  LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
                      NOINHERIT NOREPLICATION NOBYPASSRLS;

ALTER ROLE fd_airflow PASSWORD :'airflow_password';
ALTER ROLE fd_mlflow  PASSWORD :'mlflow_password';

-- CREATE DATABASE takes no IF NOT EXISTS and runs in no transaction, hence
-- \gexec: the SELECT builds the statement, \gexec executes what it returned,
-- and an existing database returns no row at all.
SELECT format('CREATE DATABASE %I OWNER %I', 'airflow', 'fd_airflow')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'airflow')
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', 'mlflow', 'fd_mlflow')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'mlflow')
\gexec

-- Each service database is closed to everyone but its owner. Revoking from
-- PUBLIC does not touch the owner, who holds its rights by ownership.
REVOKE CONNECT ON DATABASE airflow FROM PUBLIC;
REVOKE CONNECT ON DATABASE mlflow  FROM PUBLIC;

\if :app_local
-- THE BUSINESS OWNER AND ITS DATABASE, when the business database is local.
-- The same kind of owner as Scaleway's fd_owner: LOGIN, CREATEROLE, CREATEDB,
-- never SUPERUSER. Names and password come in as psql variables, quoted by
-- format(%I) and format(%L): the database name holds a hyphen.
SELECT format('CREATE ROLE %I LOGIN', :'app_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'app_user')
\gexec

SELECT format('ALTER ROLE %I LOGIN NOSUPERUSER CREATEDB CREATEROLE INHERIT '
              'NOREPLICATION NOBYPASSRLS PASSWORD %L', :'app_user', :'app_password')
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'app_db', :'app_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'app_db')
\gexec

-- Closed from the start: PUBLIC holds CONNECT on a new database, so revoking
-- from the two service roles alone would change nothing. Restated by
-- sql/ddl/150_database_connect.sql at every `init`, which reopens it to
-- fd_dashboard.
SELECT format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC, fd_airflow, fd_mlflow', :'app_db')
\gexec

\echo 'initdb : base metier creee, avec son proprietaire non superutilisateur'
\else
\echo 'initdb : base metier distante, rien de metier sur ce serveur'
\endif

\echo 'initdb : bases airflow et mlflow creees, roles fd_airflow et fd_mlflow en place'
EOSQL
