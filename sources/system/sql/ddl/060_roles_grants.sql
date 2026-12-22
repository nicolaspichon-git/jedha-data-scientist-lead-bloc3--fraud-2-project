-- Roles and append-only.
-- Block: B3.
-- Lot: B3-L0.
-- Competency: B32-C4.
-- Covers: B32-EC4-08.
--
-- The append-only property of fd_raw_events comes FROM A REVOCATION, not from a
-- convention: the role that ingests has no right to rewrite what it wrote.
-- The DO block keeps the script replayable, like the rest of the DDL.
--
-- fd_ingest and fd_report are created WITHOUT LOGIN: they are group roles and
-- cannot open a connection. The application connects as POSTGRES_USER and then
-- issues SET ROLE fd_ingest. One set of credentials to keep, and the revocation
-- below still bites: after SET ROLE the session loses the superuser attribute
-- and privilege checks apply normally. That is what makes the append-only
-- property DEMONSTRABLE -- an UPDATE on fd_raw_events fails on screen, which is
-- worth more than a promise in a document.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fd_ingest') THEN
        CREATE ROLE fd_ingest;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fd_report') THEN
        CREATE ROLE fd_report;
    END IF;
END
$$;

-- THE OWNER MAY BECOME THESE ROLES, said rather than assumed (B32-L2). The
-- owner is NOT a superuser, locally (fd_owner, created at first boot) as on
-- the managed database (Scaleway): since PostgreSQL 16
-- creating a role gives its creator ADMIN OPTION on it, but not the right to
-- SET ROLE to it. Without this grant every DAG would fail on its first
-- SET ROLE fd_ingest. Replayable: granting a membership already held is a
-- notice, not an error.
-- Named through format(%I, current_user) and not as CURRENT_USER: the
-- special role specifier is refused in GRANT ... TO by the server of the
-- managed database ("cannot use special role specifier in GRANT/REVOKE
-- ROLE"), while a local 16.x accepts it.
DO $$
BEGIN
    -- WITH SET TRUE, stated: on the managed database the GRANT is recorded
    -- under the same grantor as the membership PostgreSQL 16 gave the
    -- creator of the role (_rdb_superadmin, ADMIN without SET). A bare GRANT
    -- then only says "already granted" and changes nothing; WITH SET TRUE
    -- updates that membership in place. Locally it adds one, granted by
    -- the owner. Either way the owner may SET ROLE afterwards.
    EXECUTE format('GRANT fd_ingest, fd_report TO %I WITH SET TRUE', current_user);
    -- CHECKED, NOT ASSUMED: on 2026-12-08 the DAGs failed on the managed
    -- database with "permission denied to set role fd_ingest" while init had
    -- reported nothing. A membership without the SET option looks like a
    -- membership; only SET ROLE, or this test, tells them apart.
    IF NOT pg_has_role(current_user, 'fd_ingest', 'SET') THEN
        RAISE EXCEPTION '% ne peut pas SET ROLE fd_ingest apres le GRANT', current_user
            USING HINT = 'Lancer sql/checks/role_memberships.sql : une appartenance avec set = t, accordee par le proprietaire, doit exister.';
    END IF;
    IF NOT pg_has_role(current_user, 'fd_report', 'SET') THEN
        RAISE EXCEPTION '% ne peut pas SET ROLE fd_report apres le GRANT', current_user
            USING HINT = 'Lancer sql/checks/role_memberships.sql : une appartenance avec set = t, accordee par le proprietaire, doit exister.';
    END IF;
END
$$;

-- NO JIT FOR THE APPLICATION (21 December 2026). Section 3 of the morning report
-- crossed jit_above_cost and spent 2.3 s compiling a query that runs in 0.1 s:
-- the first JIT of a fresh connection also loads LLVM, and the DAGs open a
-- fresh connection every time. The queries of this database read thousands of
-- rows, never the millions JIT pays off on.
-- SET ON THE OWNER, the role that LOGS IN, and not on fd_ingest or fd_report:
-- PostgreSQL applies a role's settings at connection only, for the role that
-- connects, and never on SET ROLE. Named through format(%I, current_user), as
-- the GRANT above. jit is a user-settable parameter: a non-superuser owner may
-- set it on itself, on the managed database too. fd_dashboard, which logs in
-- on its own, gets the same line in 140.
DO $$
BEGIN
    EXECUTE format('ALTER ROLE %I SET jit = off', current_user);
END
$$;

GRANT SELECT, INSERT
    ON fd_raw_events, fd_quarantine, fd_transactions, fd_ground_truth
    TO fd_ingest;
GRANT SELECT, INSERT, UPDATE ON fd_pipeline_runs TO fd_ingest;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO fd_ingest;

-- UPDATE on the FEATURE COLUMNS ONLY, and this is the point rather than a
-- convenience. The backfill of B3-L4 is an UPDATE over fd_transactions, so the
-- ingesting role needs the privilege -- but granting it on the whole table would
-- also let it rewrite an amount, a timestamp, a client_key or a merchant.
--
-- A column-level grant says exactly what is allowed: the features are derived
-- and may be recomputed; the business facts of a transaction are written once
-- and never again. The same reasoning as the revocation on fd_raw_events above,
-- applied one level finer.
--
-- preflight() checks it the same way: it tries to update a business column and
-- requires the attempt to fail.
GRANT UPDATE (f_tx_count, f_avg_amount, f_home_distance_km)
    ON fd_transactions TO fd_ingest;

REVOKE UPDATE, DELETE, TRUNCATE ON fd_raw_events FROM fd_ingest;

GRANT SELECT
    ON fd_transactions, fd_ground_truth, fd_quarantine, fd_pipeline_runs
    TO fd_report;
