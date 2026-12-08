-- The only role of the project that may destroy.
-- Block: B3.
-- Lot: B3-Q3.
-- Competency: B32-C4.
-- Covers: B32-EC4-08, B32-EI4-02.
--
-- WHY A ROLE OF ITS OWN AND NOT A GRANT TO fd_ingest. The append-only property
-- of the raw zone is a REVOCATION (060_roles_grants.sql): the role that writes
-- has no right to delete, and B3-L1 demonstrates it on screen. Granting DELETE to
-- fd_ingest so that the purge could run would undo that property for every
-- task of every DAG -- the whole chain would gain the right to erase the raw
-- zone so that one weekly job could.
--
-- So the right to destroy is a role of its own, used by one process, and the
-- separation is enforced by the database rather than promised in a document.
--
-- WHAT IT CANNOT DO, and this is the part that matters:
--   * it cannot touch fd_transactions, fd_ground_truth, fd_scores, fd_frauds
--     or fd_reports -- no grant at all. "The purge did not overflow into the
--     exploited layer" is therefore not a check that could be forgotten: it is
--     a privilege the session does not hold. B3-Q6 verifies the digest as well,
--     because a property worth having is worth measuring.
--   * it cannot delete from fd_pipeline_runs. The fingerprints recorded in B3-Q1
--     are what remains of a purged batch; the process that deletes the data
--     must not be able to delete the evidence of what it deleted.
--   * it cannot INSERT or UPDATE in the raw zone or the quarantine: a purge
--     removes, it does not rewrite.
--
-- The UPDATE it does hold on fd_pipeline_runs is for the resumption marker of
-- a chunked purge (fraud/purge.py): a purge interrupted between two slices
-- must be resumable, and what says so is written beside the fingerprint.
--
-- No LOGIN, like the other two: the application connects as POSTGRES_USER and
-- issues SET ROLE, so the privileges below genuinely apply.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fd_purge') THEN
        CREATE ROLE fd_purge;
    END IF;
END
$$;

-- The owner may SET ROLE fd_purge on a managed database too, where it is not a
-- superuser: see 060_roles_grants.sql (B32-L2).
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
    EXECUTE format('GRANT fd_purge TO %I WITH SET TRUE', current_user);
    -- CHECKED, NOT ASSUMED: on 2026-12-08 the DAGs failed on the managed
    -- database with "permission denied to set role fd_ingest" while init had
    -- reported nothing. A membership without the SET option looks like a
    -- membership; only SET ROLE, or this test, tells them apart.
    IF NOT pg_has_role(current_user, 'fd_purge', 'SET') THEN
        RAISE EXCEPTION '% ne peut pas SET ROLE fd_purge apres le GRANT', current_user
            USING HINT = 'Lancer sql/checks/role_memberships.sql : une appartenance avec set = t, accordee par le proprietaire, doit exister.';
    END IF;
END
$$;

GRANT SELECT, DELETE ON fd_raw_events TO fd_purge;
GRANT SELECT, DELETE ON fd_quarantine TO fd_purge;
GRANT SELECT, UPDATE ON fd_pipeline_runs TO fd_purge;

-- Never granted, and said out loud so that a later hand does not add them
-- without meeting this reasoning.
REVOKE INSERT, UPDATE, TRUNCATE ON fd_raw_events  FROM fd_purge;
REVOKE INSERT, UPDATE, TRUNCATE ON fd_quarantine  FROM fd_purge;
REVOKE INSERT, DELETE, TRUNCATE ON fd_pipeline_runs FROM fd_purge;
