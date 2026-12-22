-- THE MLFLOW REGISTRY ON THE MANAGED SERVER (B32-L5F): its database and its role.
-- Block: B32.
-- Lot: B32-L5F.
-- Competency: B32-C1, B32-C4.
-- Covers: B32-EI2-05, B32-EC4-08B.
--
-- WHY THERE. On the instance (B32-L5H) the registry must survive the machine:
-- the model versions, their runs and their parameters are what scoring loads
-- (models:/fraud_scoring/<version>). The managed server is backed up and the
-- instance is not, so the registry moves next to the business data -- in a
-- database of its OWN, owned by fd_mlflow, exactly as on the stack's server
-- (sql/initdb/010_databases.sh). The artifacts go to the bucket (B32-L5I).
--
-- Played by `.\fd-manager.ps1 init` when the business database is remote,
-- under its owner (fd_owner: LOGIN CREATEDB CREATEROLE, never SUPERUSER). Until
-- the cut-over the database stays empty: the PC's MLflow keeps its registry on
-- the stack's server, and `mlflow-migrate` copies it on the day.
--
-- Replayable: every statement checks before it creates, and the password
-- (MLFLOW_DB_PASSWORD, .env) is applied again on every run.

-- The role. NOSUPERUSER, NOREPLICATION and NOBYPASSRLS are not written: a
-- non-superuser may not even name them (see 140_dashboard_role.sql); they are
-- the defaults of CREATE ROLE.
SELECT 'CREATE ROLE fd_mlflow LOGIN'
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fd_mlflow') \gexec
ALTER ROLE fd_mlflow LOGIN NOCREATEDB NOCREATEROLE NOINHERIT;

\if :{?mlflow_password}
ALTER ROLE fd_mlflow PASSWORD :'mlflow_password';
\echo 'fd_mlflow : mot de passe applique'
\else
\echo 'fd_mlflow : aucun mot de passe fourni, le role ne peut pas se connecter'
\endif

-- PostgreSQL 16: to give a database to fd_mlflow, its creator must be able to
-- SET ROLE to it. The membership granted with CREATE ROLE carries ADMIN but not
-- SET, so it is granted here -- WITHOUT INHERIT: fd_owner does not acquire
-- fd_mlflow's rights by merely being connected.
-- The owner is NAMED, read by \gset: GRANT of a role refuses the special
-- specifier CURRENT_USER ("cannot use special role specifier", 16 December).
SELECT current_user AS owner \gset
GRANT fd_mlflow TO :"owner" WITH INHERIT FALSE, SET TRUE;

-- OWNER of its database: since PostgreSQL 15 the public schema belongs to
-- pg_database_owner, which is what lets MLflow create its tables.
-- CREATE DATABASE cannot run in a transaction block, hence \gexec.
SELECT 'CREATE DATABASE mlflow OWNER fd_mlflow'
 WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'mlflow') \gexec

-- Closed to everyone else: a new database grants CONNECT and TEMPORARY to
-- PUBLIC, which would let fd_dashboard in. Its owner keeps both.
REVOKE CONNECT, TEMPORARY ON DATABASE mlflow FROM PUBLIC;
