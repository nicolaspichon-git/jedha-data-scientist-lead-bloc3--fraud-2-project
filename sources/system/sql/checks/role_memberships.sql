-- Who may become which fd_ role, as the server sees it.
-- Block: B32.
-- Lot: B32-L2.
-- Competency: B32-C4.
--
-- WRITTEN FOR A FAILURE: "permission denied to set role fd_ingest" on the
-- managed database, 2026-12-08. SET ROLE needs a membership carrying the SET
-- option (PostgreSQL 16 and later) or any membership (15 and earlier). This
-- file shows the server version, who the session is, and every membership in
-- an fd_ role with its options and its grantor -- enough to tell a missing
-- grant from a grant without SET.
\pset footer off
SELECT version() AS server, current_user AS session_user_now,
       (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) AS superuser;

SELECT current_setting('server_version_num')::int >= 160000 AS pg16 \gset
\if :pg16
SELECT r.rolname AS role, m.rolname AS member, g.rolname AS grantor,
       am.admin_option AS admin, am.inherit_option AS inherit, am.set_option AS set
FROM   pg_auth_members am
JOIN   pg_roles r ON r.oid = am.roleid
JOIN   pg_roles m ON m.oid = am.member
JOIN   pg_roles g ON g.oid = am.grantor
WHERE  r.rolname LIKE 'fd\_%'
ORDER  BY 1, 2, 3;

SELECT rolname AS role,
       pg_has_role(current_user, rolname, 'SET')    AS can_set,
       pg_has_role(current_user, rolname, 'MEMBER') AS is_member
FROM   pg_roles
WHERE  rolname IN ('fd_ingest', 'fd_report', 'fd_purge')
ORDER  BY 1;
\else
SELECT r.rolname AS role, m.rolname AS member, g.rolname AS grantor,
       am.admin_option AS admin
FROM   pg_auth_members am
JOIN   pg_roles r ON r.oid = am.roleid
JOIN   pg_roles m ON m.oid = am.member
LEFT   JOIN pg_roles g ON g.oid = am.grantor
WHERE  r.rolname LIKE 'fd\_%'
ORDER  BY 1, 2, 3;

SELECT rolname AS role,
       pg_has_role(current_user, rolname, 'MEMBER') AS is_member
FROM   pg_roles
WHERE  rolname IN ('fd_ingest', 'fd_report', 'fd_purge')
ORDER  BY 1;
\endif
