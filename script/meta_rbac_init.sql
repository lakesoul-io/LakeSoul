-- SPDX-FileCopyrightText: 2023 LakeSoul Contributors
--
-- SPDX-License-Identifier: Apache-2.0

-- Row-level security for LakeSoul metadata.
--
-- Existing deployments: run script/migrate_acl.sql first (it adds the ACL
-- objects and preserves pre-ACL tables), then run this file to install the
-- functions and policies. Fresh deployments get the schema from meta_init.sql.
--
-- `domain` is the tenant boundary. ACLs refine access inside a domain and may
-- grant read-only access across domains. The functions below are the single
-- SQL implementation of the ACL rules; the Rust resolver in
-- `rust/lakesoul-metadata/src/acl.rs` mirrors them for the pg-wire application
-- layer and the S3 proxy.

CREATE INDEX CONCURRENTLY IF NOT EXISTS namespace_domain_index ON namespace (domain);
CREATE INDEX CONCURRENTLY IF NOT EXISTS table_info_domain_index ON table_info (domain);
CREATE INDEX CONCURRENTLY IF NOT EXISTS table_path_id_domain_index ON table_path_id (domain);
CREATE INDEX CONCURRENTLY IF NOT EXISTS table_name_id_domain_index ON table_name_id (domain);
CREATE INDEX CONCURRENTLY IF NOT EXISTS data_commit_info_domain_index ON data_commit_info (domain);
CREATE INDEX CONCURRENTLY IF NOT EXISTS partition_info_domain_index ON partition_info (domain);

-- Domains the session acts in. A direct Spark/Flink/Python job carries its
-- workspace in LAKESOUL_CURRENT_DOMAIN, which the metadata client sets as the
-- `lakesoul.current_domain` GUC on connect. Jobs that do not set it keep the
-- legacy PG-role-derived domains.
CREATE OR REPLACE FUNCTION lakesoul_current_domains(p_user TEXT)
RETURNS TEXT[]
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    WITH memberships AS (
        SELECT coalesce(array_agg(r.rolname::TEXT ORDER BY r.rolname), ARRAY[]::TEXT[])
               AS domains
        FROM pg_roles r
        WHERE CASE
                  WHEN EXISTS (SELECT 1 FROM pg_roles u WHERE u.rolname = p_user)
                  THEN pg_has_role(p_user, r.oid, 'member')
                  ELSE false
              END
          AND r.rolname NOT LIKE 'base\_%' ESCAPE '\'
          AND r.rolname NOT LIKE '%\_admins' ESCAPE '\'
          AND r.rolname NOT LIKE '%\_users' ESCAPE '\'
    ), selected AS (
        SELECT nullif(current_setting('lakesoul.current_domain', true), '') AS domain
    )
    SELECT CASE
        WHEN (SELECT domain FROM selected) IS NULL
            THEN (SELECT domains FROM memberships)
        -- The GUC is a workspace selector, not a grant: it may only narrow the
        -- set the user already belongs to. An unknown domain fails closed.
        WHEN EXISTS (
            SELECT 1 FROM unnest((SELECT domains FROM memberships)) AS member(domain)
            WHERE member.domain = (SELECT domain FROM selected)
        ) THEN ARRAY[(SELECT domain FROM selected)]::TEXT[]
        ELSE ARRAY[]::TEXT[]
    END;
$$;

CREATE OR REPLACE FUNCTION lakesoul_is_domain_admin(p_domain TEXT, p_user TEXT)
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT EXISTS (
               SELECT 1 FROM domain_admin da
               WHERE da.domain = p_domain AND da.user_name = p_user
           )
        OR CASE
               WHEN EXISTS (SELECT 1 FROM pg_roles u WHERE u.rolname = p_user)
               THEN EXISTS (
                   SELECT 1 FROM pg_roles r
                   WHERE r.rolname = p_domain || '_admins'
                     AND pg_has_role(p_user, r.oid, 'member')
               )
               ELSE false
           END;
$$;

-- PostgreSQL role membership, used by group ACL grants. A JWT-only user
-- without a PG role simply has no role memberships.
CREATE OR REPLACE FUNCTION lakesoul_user_is_role(p_user TEXT, p_role TEXT)
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT EXISTS (
        SELECT 1
        FROM pg_roles u
        JOIN pg_roles r ON r.rolname = p_role
        WHERE u.rolname = p_user
          AND pg_has_role(u.oid, r.oid, 'member')
    );
$$;

-- Effective table privilege for an explicit domain set: none / ro / rw.
CREATE OR REPLACE FUNCTION lakesoul_table_privilege_for_domains(
    p_table_id TEXT, p_user TEXT, p_domains TEXT[]
)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    WITH ti AS (
        SELECT domain, creator FROM table_info WHERE table_id = p_table_id
    )
    SELECT CASE
        WHEN (SELECT count(*) FROM ti) = 0 THEN NULL
        WHEN (SELECT domain FROM ti) IN ('public', 'lake-public') THEN 'rw'
        -- Owner and space-admin rights are identities in the table's domain.
        -- They only apply when that domain is in the caller's session set;
        -- a cross-domain session gets what an explicit ACL grants it.
        WHEN (SELECT domain FROM ti) = ANY (p_domains)
             AND lakesoul_is_domain_admin((SELECT domain FROM ti), p_user)
            THEN 'rw'
        WHEN (SELECT domain FROM ti) = ANY (p_domains)
             AND (SELECT creator FROM ti) = p_user
            THEN 'rw'
        ELSE coalesce(
            (
                SELECT CASE
                    WHEN a.privilege = 'none' THEN 'none'
                    WHEN a.privilege = 'rw'
                         AND (SELECT domain FROM ti) = ANY (p_domains) THEN 'rw'
                    WHEN a.privilege = 'rw' THEN 'ro'
                    ELSE a.privilege
                END
                FROM table_acl a
                WHERE a.table_id = p_table_id
                  AND (
                      (a.grantee_kind = 'user'
                       AND a.grantee_domain = ANY (p_domains)
                       AND a.grantee = p_user)
                      OR
                      (a.grantee_kind = 'domain'
                       AND a.grantee_domain = (SELECT domain FROM ti)
                       AND (SELECT domain FROM ti) = ANY (p_domains))
                      OR
                      (a.grantee_kind = 'group'
                       AND lakesoul_user_is_role(p_user, a.grantee))
                  )
                ORDER BY CASE a.grantee_kind
                         WHEN 'user' THEN 0 WHEN 'group' THEN 1 ELSE 2 END
                LIMIT 1
            ),
            CASE
                WHEN (SELECT domain FROM ti) = ANY (p_domains) THEN 'ro'
                ELSE 'none'
            END
        )
    END;
$$;

-- RLS path: derive the PG user's domains from its role memberships.


-- Explicit-domain path (S3 proxy sidecars and the pg-wire application layer).
CREATE OR REPLACE FUNCTION lakesoul_table_privilege(
    p_table_id TEXT, p_user TEXT, p_domain TEXT
)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT lakesoul_table_privilege_for_domains(
        p_table_id, p_user, ARRAY[p_domain]::TEXT[]
    );
$$;


CREATE OR REPLACE FUNCTION lakesoul_table_privilege_by_path(p_path TEXT, p_user TEXT)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT lakesoul_table_privilege_for_domains(
        ti.table_id, p_user, lakesoul_current_domains(p_user)
    )
    FROM table_path_id p
    JOIN table_info ti ON ti.table_id = p.table_id
    WHERE p.table_path = p_path;
$$;

-- Effective namespace privilege for an explicit domain set. A namespace is an
-- upper bound for its tables.
CREATE OR REPLACE FUNCTION lakesoul_namespace_privilege_for_domains(
    p_namespace TEXT, p_user TEXT, p_domains TEXT[]
)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    WITH ns AS (
        SELECT domain, creator FROM namespace WHERE namespace = p_namespace
    )
    SELECT CASE
        WHEN (SELECT count(*) FROM ns) = 0 THEN NULL
        WHEN (SELECT domain FROM ns) IN ('public', 'lake-public') THEN 'rw'
        -- As with tables, owner/admin rights only apply in a session that
        -- includes the namespace's domain.
        WHEN (SELECT domain FROM ns) = ANY (p_domains)
             AND lakesoul_is_domain_admin((SELECT domain FROM ns), p_user)
            THEN 'rw'
        WHEN (SELECT domain FROM ns) = ANY (p_domains)
             AND (SELECT creator FROM ns) = p_user
            THEN 'rw'
        WHEN (SELECT domain FROM ns) = ANY (p_domains) THEN coalesce(
            (
                SELECT na.privilege
                FROM namespace_acl na
                WHERE na.namespace = p_namespace
                  AND (
                      (na.grantee_kind = 'user'
                       AND na.grantee_domain = ANY (p_domains)
                       AND na.grantee = p_user)
                      OR
                      (na.grantee_kind = 'domain'
                       AND na.grantee_domain = (SELECT domain FROM ns)
                       AND (SELECT domain FROM ns) = ANY (p_domains))
                  )
                ORDER BY CASE na.grantee_kind WHEN 'user' THEN 0 ELSE 1 END
                LIMIT 1
            ),
            'rw'
        )
        WHEN EXISTS (
            SELECT 1 FROM table_info ti
            WHERE ti.table_namespace = p_namespace
              AND lakesoul_table_privilege_for_domains(
                      ti.table_id, p_user, p_domains
                  ) IN ('ro', 'rw')
        ) THEN 'ro'
        ELSE 'none'
    END;
$$;

CREATE OR REPLACE FUNCTION lakesoul_namespace_privilege(p_namespace TEXT, p_user TEXT)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT lakesoul_namespace_privilege_for_domains(
        p_namespace, p_user, lakesoul_current_domains(p_user)
    );
$$;


-- A table's effective privilege is capped by the namespace privilege, as the
-- pg-wire AclView does. This is the resolver used for session-scoped lookups
-- (by id or by path).
CREATE OR REPLACE FUNCTION lakesoul_effective_table_privilege_for_domains(
    p_table_id TEXT, p_user TEXT, p_domains TEXT[]
)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    WITH resolved AS (
        SELECT ti.table_namespace,
               lakesoul_table_privilege_for_domains(
                   p_table_id, p_user, p_domains
               ) AS table_priv
        FROM table_info ti
        WHERE ti.table_id = p_table_id
    )
    SELECT CASE
        WHEN (SELECT count(*) FROM resolved) = 0 THEN NULL
        WHEN (SELECT table_priv FROM resolved) = 'none' THEN 'none'
        WHEN lakesoul_namespace_privilege_for_domains(
                 (SELECT table_namespace FROM resolved), p_user, p_domains
             ) = 'none' THEN 'none'
        WHEN (SELECT table_priv FROM resolved) = 'ro'
             OR lakesoul_namespace_privilege_for_domains(
                    (SELECT table_namespace FROM resolved), p_user, p_domains
                ) = 'ro' THEN 'ro'
        ELSE 'rw'
    END;
$$;

-- Canonical object key for path comparisons: strip the URL scheme and the
-- slash run after it, but keep the bucket and object path. `s3://b/t`,
-- `s3a://b/t`, `s3n://b/t` and `file:///b/t` all compare as `b/t`, so a
-- caller cannot bypass a path ACL by spelling the same object with another
-- scheme. Trailing slashes are removed by the caller-facing functions.
CREATE OR REPLACE FUNCTION lakesoul_object_path(p_path TEXT)
RETURNS TEXT
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT rtrim(
        ltrim(
            regexp_replace(coalesce(p_path, ''), '^[A-Za-z0-9+.-]+:/+', ''),
            '/'
        ),
        '/'
    );
$$;

CREATE OR REPLACE FUNCTION lakesoul_table_privilege_by_path(
    p_path TEXT, p_user TEXT, p_domain TEXT
)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT lakesoul_effective_table_privilege_for_domains(
        ti.table_id, p_user, ARRAY[p_domain]::TEXT[]
    )
    FROM table_path_id p
    JOIN table_info ti ON ti.table_id = p.table_id
    WHERE p.table_path = p_path
       OR lakesoul_object_path(p.table_path) = lakesoul_object_path(p_path);
$$;

-- Resolve a file or directory path to the table directory that contains it.
-- Unlike the direct-access predicate this never treats a parent directory as a
-- table, so an S3 list of the bucket or a namespace root does not inherit the
-- ACL of every table below it.
CREATE OR REPLACE FUNCTION lakesoul_table_privilege_by_prefix(
    p_path TEXT, p_user TEXT, p_domain TEXT
)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    WITH candidates AS (
        SELECT ti.table_id,
               length(lakesoul_object_path(p.table_path)) AS depth
        FROM table_path_id p
        JOIN table_info ti ON ti.table_id = p.table_id
        WHERE lakesoul_object_path(p.table_path) = lakesoul_object_path(p_path)
           OR left(
                  lakesoul_object_path(p_path),
                  length(lakesoul_object_path(p.table_path)) + 1
              ) = lakesoul_object_path(p.table_path) || '/'
        ORDER BY depth DESC
        LIMIT 1
    )
    SELECT lakesoul_effective_table_privilege_for_domains(
        table_id, p_user, ARRAY[p_domain]::TEXT[]
    )
    FROM candidates;
$$;

-- Whether a direct (file-level) read of this table would bypass row or column
-- restrictions. The S3 proxy uses it to refuse direct access to tables whose
-- Whether the effective PostgreSQL role has a global row-security bypass:
-- superuser, BYPASSRLS, or membership in the cluster super-admin role.
CREATE OR REPLACE FUNCTION lakesoul_user_globally_bypasses_rls(p_user TEXT)
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT coalesce((
        SELECT r.rolsuper OR r.rolbypassrls
        FROM pg_roles r
        WHERE r.rolname = p_user
    ), false)
    OR lakesoul_user_is_role(p_user, 'base_super_admin_role');
$$;

-- Domain-scoped bypass from the pg-wire user directory. A legacy JWT-only
-- deployment may not have the directory, so the lookup is guarded.
CREATE OR REPLACE FUNCTION lakesoul_domain_user_bypasses_rls(
    p_user TEXT, p_domain TEXT
)
RETURNS BOOLEAN
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
BEGIN
    -- A legacy JWT-only deployment may not have the directory, and a
    -- pre-release 4.1 database may not have run the column migration yet.
    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'domain_user'
          AND column_name = 'bypass_rls'
    ) THEN
        RETURN false;
    END IF;
    RETURN EXISTS (
        SELECT 1
        FROM domain_user du
        WHERE du.user_name = p_user
          AND du.domain = p_domain
          AND du.bypass_rls
    );
END
$$;

-- rows/columns are only enforced by the SQL gateway. `privilege` is the
-- effective table-level value: a column-only grant resolves to `none` and is
-- treated as restricted, because a file contains every column.
CREATE OR REPLACE FUNCTION lakesoul_direct_access_restricted_by_path(
    p_path TEXT, p_user TEXT, p_domain TEXT
)
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    WITH target AS (
        SELECT ti.table_id,
               ti.domain,
               coalesce(ti.creator, '') AS creator,
               coalesce(ti.properties, '{}'::json) AS properties,
               lakesoul_effective_table_privilege_for_domains(
                   ti.table_id, p_user, ARRAY[p_domain]::TEXT[]
               ) AS privilege
        FROM table_path_id p
        JOIN table_info ti ON ti.table_id = p.table_id
        -- A foreign table may point at the table root, a partition
        -- subdirectory, or a parent directory. All three can expose the
        -- restricted table's files, so compare on object-path boundaries.
        -- The scheme is ignored so `s3a://` cannot bypass a `s3://` table.
        WHERE lakesoul_object_path(p.table_path) = lakesoul_object_path(p_path)
           OR left(
                  lakesoul_object_path(p_path),
                  length(lakesoul_object_path(p.table_path)) + 1
              ) = lakesoul_object_path(p.table_path) || '/'
           OR left(
                  lakesoul_object_path(p.table_path),
                  length(lakesoul_object_path(p_path)) + 1
              ) = lakesoul_object_path(p_path) || '/'
    )
    SELECT coalesce((
        SELECT bool_or(CASE
            -- IVM state and derived-step tables carry intermediate rows and
            -- aggregate state; they are never user-facing relations.
            WHEN (t.properties ->> 'lakesoul.ivm.internal') = 'true'
                THEN true
            WHEN t.privilege IS NULL OR t.privilege = 'none' THEN true
            -- A global bypass applies everywhere; a domain bypass only to
            -- tables in the acting domain. The privilege check above keeps a
            -- column-only grant fail-closed.
            WHEN lakesoul_user_globally_bypasses_rls(p_user)
                 OR (t.domain = p_domain
                     AND lakesoul_domain_user_bypasses_rls(p_user, p_domain))
                THEN false
            WHEN coalesce(r.enabled, false)
                 AND NOT EXISTS (
                     SELECT 1 FROM domain_admin da
                     WHERE da.domain = t.domain
                       AND da.user_name = p_user
                       AND t.domain = p_domain
                 )
                 -- Ownership and admin rights are identities in the table's
                 -- domain. A token acting in another domain is an ordinary
                 -- granted reader and stays subject to row security.
                 AND (t.creator <> p_user
                      OR t.domain <> p_domain
                      OR coalesce(r.forced, false))
                THEN true
            ELSE false
        END)
        FROM target t
        LEFT JOIN table_rls r ON r.table_id = t.table_id
    ), false);
$$;

-- Index shard prefixes are derived from a table path in the object store:
-- `{table}/{_vector_index|_text_index}/{column}/{partition}/{bucket}`. The
-- scheme (and, for S3, the bucket) is stripped because the store already
-- knows it. Normalize both sides the same way to map a shard back to its
-- table without a separate table_id column.
CREATE OR REPLACE FUNCTION lakesoul_normalized_path(p_path TEXT)
RETURNS TEXT
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT ltrim(
        regexp_replace(
            coalesce(p_path, ''), '^[A-Za-z0-9+.-]+://([^/]+/)?', ''
        ),
        '/'
    );
$$;

CREATE OR REPLACE FUNCTION lakesoul_index_prefix_table_id(p_prefix TEXT)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    WITH base AS (
        SELECT lakesoul_normalized_path(
            CASE
                WHEN strpos(p_prefix, '/_vector_index/') > 0
                    THEN left(p_prefix, strpos(p_prefix, '/_vector_index/') - 1)
                WHEN strpos(p_prefix, '/_text_index/') > 0
                    THEN left(p_prefix, strpos(p_prefix, '/_text_index/') - 1)
                ELSE p_prefix
            END
        ) AS path
    )
    SELECT p.table_id
    FROM table_path_id p
    CROSS JOIN base
    WHERE lakesoul_normalized_path(p.table_path) = base.path
    LIMIT 1;
$$;

CREATE INDEX CONCURRENTLY IF NOT EXISTS table_path_id_normalized_path_index
    ON table_path_id (lakesoul_normalized_path(table_path));

CREATE INDEX CONCURRENTLY IF NOT EXISTS table_path_id_object_path_index
    ON table_path_id (lakesoul_object_path(table_path));

CREATE OR REPLACE FUNCTION lakesoul_table_privilege(p_table_id TEXT, p_user TEXT)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT lakesoul_effective_table_privilege_for_domains(
        p_table_id, p_user, lakesoul_current_domains(p_user)
    );
$$;

CREATE OR REPLACE FUNCTION lakesoul_can_manage_table(p_table_id TEXT, p_user TEXT)
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT EXISTS (
        SELECT 1 FROM table_info ti
        WHERE ti.table_id = p_table_id
          AND (ti.domain IN ('public', 'lake-public')
               OR ti.domain = ANY (lakesoul_current_domains(p_user)))
          AND (ti.creator = p_user
               OR lakesoul_is_domain_admin(ti.domain, p_user))
    );
$$;

CREATE OR REPLACE FUNCTION lakesoul_can_manage_namespace(p_namespace TEXT, p_user TEXT)
RETURNS BOOLEAN
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT EXISTS (
        SELECT 1 FROM namespace n
        WHERE n.namespace = p_namespace
          AND (n.domain IN ('public', 'lake-public')
               OR n.domain = ANY (lakesoul_current_domains(p_user)))
          AND (n.creator = p_user
               OR lakesoul_is_domain_admin(n.domain, p_user))
    );
$$;

-- IVM internals belong to the materialized-view table they maintain. The
-- runtime stores that table in `ivm.states` under role `mv`; its ACL follows
-- the target table the view was created for.
CREATE OR REPLACE FUNCTION lakesoul_ivm_view_privilege(
    p_view_id TEXT, p_user TEXT
)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT lakesoul_table_privilege(s.table_id, p_user)
    FROM ivm.states s
    WHERE s.view_id = p_view_id AND s.role = 'mv'
    LIMIT 1;
$$;

-- Subscriptions are managed by whoever owns every target table. A
-- subscription with no targets (being created) is not visible to tenants.
CREATE OR REPLACE FUNCTION lakesoul_subscription_privilege(
    p_subscription_id TEXT, p_user TEXT
)
RETURNS TEXT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1 FROM subscription.tables
            WHERE subscription_id = p_subscription_id
        ) THEN 'none'
        WHEN EXISTS (
            SELECT 1 FROM subscription.tables
            WHERE subscription_id = p_subscription_id
              AND coalesce(
                      lakesoul_table_privilege(target_table_id, p_user), 'none'
                  ) <> 'rw'
        ) THEN 'none'
        ELSE 'rw'
    END;
$$;

-- ---------------------------------------------------------------------------
-- Row-level security
-- ---------------------------------------------------------------------------
ALTER TABLE namespace ENABLE ROW LEVEL SECURITY;
ALTER TABLE table_info ENABLE ROW LEVEL SECURITY;
ALTER TABLE table_name_id ENABLE ROW LEVEL SECURITY;
ALTER TABLE table_path_id ENABLE ROW LEVEL SECURITY;
ALTER TABLE partition_info ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_commit_info ENABLE ROW LEVEL SECURITY;
-- The compaction discard queue names object-store paths. It must follow the
-- table the path belongs to, and a row may only enqueue files under that same
-- table; otherwise a tenant could make the cleaner delete another table's
-- files.
ALTER TABLE discard_compressed_file_info ENABLE ROW LEVEL SECURITY;
ALTER TABLE table_acl ENABLE ROW LEVEL SECURITY;
ALTER TABLE namespace_acl ENABLE ROW LEVEL SECURITY;
ALTER TABLE domain_admin ENABLE ROW LEVEL SECURITY;
ALTER TABLE table_rls ENABLE ROW LEVEL SECURITY;
ALTER TABLE row_policy ENABLE ROW LEVEL SECURITY;
ALTER TABLE table_column_acl ENABLE ROW LEVEL SECURITY;
-- Time-travel and index metadata are written by services but readable by
-- direct metadata clients. They follow the table they describe, so a tenant
-- role cannot enumerate another domain's snapshots or index shards.
ALTER TABLE table_snapshot ENABLE ROW LEVEL SECURITY;
ALTER TABLE snapshot_commit ENABLE ROW LEVEL SECURITY;
ALTER TABLE table_snapshot_tag ENABLE ROW LEVEL SECURITY;
ALTER TABLE index_shard ENABLE ROW LEVEL SECURITY;
ALTER TABLE index_commit ENABLE ROW LEVEL SECURITY;
ALTER TABLE index_lease ENABLE ROW LEVEL SECURITY;
ALTER TABLE index_read_lease ENABLE ROW LEVEL SECURITY;
ALTER TABLE index_drop ENABLE ROW LEVEL SECURITY;
-- PostgreSQL front-end objects. The pg-wire service account owns these
-- tables and bypasses RLS; a direct metadata client sees only the views and
-- schemas of namespaces it can read.
ALTER TABLE pg.views ENABLE ROW LEVEL SECURITY;
ALTER TABLE pg.schemas ENABLE ROW LEVEL SECURITY;
-- Service-owned schemas. They carry connection strings (federation,
-- subscription), job SQL/results and IVM state, so a tenant role that is
-- granted one of these tables still sees only its own domain's rows.
ALTER TABLE federation.servers ENABLE ROW LEVEL SECURITY;
ALTER TABLE federation.foreign_tables ENABLE ROW LEVEL SECURITY;
ALTER TABLE federation.user_mappings ENABLE ROW LEVEL SECURITY;
ALTER TABLE job.queries ENABLE ROW LEVEL SECURITY;
ALTER TABLE ivm.views ENABLE ROW LEVEL SECURITY;
ALTER TABLE ivm.cursors ENABLE ROW LEVEL SECURITY;
ALTER TABLE ivm.epochs ENABLE ROW LEVEL SECURITY;
ALTER TABLE ivm.states ENABLE ROW LEVEL SECURITY;
ALTER TABLE ivm.consumers ENABLE ROW LEVEL SECURITY;
ALTER TABLE ivm.view_commits ENABLE ROW LEVEL SECURITY;
ALTER TABLE ivm.view_locks ENABLE ROW LEVEL SECURITY;
ALTER TABLE ivm.view_partitions ENABLE ROW LEVEL SECURITY;
ALTER TABLE subscription.subscriptions ENABLE ROW LEVEL SECURITY;
ALTER TABLE subscription.tables ENABLE ROW LEVEL SECURITY;
ALTER TABLE subscription.progress ENABLE ROW LEVEL SECURITY;
ALTER TABLE subscription.mysql_state ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS read_policy ON namespace;
DROP POLICY IF EXISTS update_policy ON namespace;
DROP POLICY IF EXISTS insert_policy ON namespace;
DROP POLICY IF EXISTS delete_policy ON namespace;
DROP POLICY IF EXISTS namespace_read_policy ON namespace;
DROP POLICY IF EXISTS domain_only_policy ON namespace;
DROP POLICY IF EXISTS read_policy ON table_info;
DROP POLICY IF EXISTS domain_only_policy ON table_info;
DROP POLICY IF EXISTS table_info_read_policy ON table_info;
DROP POLICY IF EXISTS table_info_readwrite_policy ON table_info;
DROP POLICY IF EXISTS domain_only_policy ON table_name_id;
DROP POLICY IF EXISTS table_name_id_read_policy ON table_name_id;
DROP POLICY IF EXISTS table_name_id_readwrite_policy ON table_name_id;
DROP POLICY IF EXISTS domain_only_policy ON table_path_id;
DROP POLICY IF EXISTS table_path_id_read_policy ON table_path_id;
DROP POLICY IF EXISTS table_path_id_readwrite_policy ON table_path_id;
DROP POLICY IF EXISTS domain_only_policy ON partition_info;
DROP POLICY IF EXISTS partition_info_read_policy ON partition_info;
DROP POLICY IF EXISTS partition_info_readwrite_policy ON partition_info;
DROP POLICY IF EXISTS domain_only_policy ON data_commit_info;
DROP POLICY IF EXISTS data_commit_info_read_policy ON data_commit_info;
DROP POLICY IF EXISTS data_commit_info_readwrite_policy ON data_commit_info;
DROP POLICY IF EXISTS namespace_read_acl ON namespace;
DROP POLICY IF EXISTS namespace_insert_acl ON namespace;
DROP POLICY IF EXISTS namespace_update_acl ON namespace;
DROP POLICY IF EXISTS namespace_delete_acl ON namespace;
DROP POLICY IF EXISTS table_info_read_acl ON table_info;
DROP POLICY IF EXISTS table_info_insert_acl ON table_info;
DROP POLICY IF EXISTS table_info_update_acl ON table_info;
DROP POLICY IF EXISTS table_info_delete_acl ON table_info;
DROP POLICY IF EXISTS table_name_id_read_acl ON table_name_id;
DROP POLICY IF EXISTS table_name_id_insert_acl ON table_name_id;
DROP POLICY IF EXISTS table_name_id_update_acl ON table_name_id;
DROP POLICY IF EXISTS table_name_id_delete_acl ON table_name_id;
DROP POLICY IF EXISTS table_path_id_read_acl ON table_path_id;
DROP POLICY IF EXISTS table_path_id_insert_acl ON table_path_id;
DROP POLICY IF EXISTS table_path_id_update_acl ON table_path_id;
DROP POLICY IF EXISTS table_path_id_delete_acl ON table_path_id;
DROP POLICY IF EXISTS partition_info_read_acl ON partition_info;
DROP POLICY IF EXISTS partition_info_write_acl ON partition_info;
DROP POLICY IF EXISTS data_commit_info_read_acl ON data_commit_info;
DROP POLICY IF EXISTS data_commit_info_write_acl ON data_commit_info;
DROP POLICY IF EXISTS discard_compressed_file_info_read_acl ON discard_compressed_file_info;
DROP POLICY IF EXISTS discard_compressed_file_info_write_acl ON discard_compressed_file_info;
DROP POLICY IF EXISTS table_acl_read_acl ON table_acl;
DROP POLICY IF EXISTS table_acl_write_acl ON table_acl;
DROP POLICY IF EXISTS namespace_acl_read_acl ON namespace_acl;
DROP POLICY IF EXISTS namespace_acl_write_acl ON namespace_acl;
DROP POLICY IF EXISTS domain_admin_read_acl ON domain_admin;
DROP POLICY IF EXISTS domain_admin_write_acl ON domain_admin;
DROP POLICY IF EXISTS table_rls_read_acl ON table_rls;
DROP POLICY IF EXISTS table_rls_write_acl ON table_rls;
DROP POLICY IF EXISTS row_policy_read_acl ON row_policy;
DROP POLICY IF EXISTS row_policy_write_acl ON row_policy;
DROP POLICY IF EXISTS table_column_acl_read_acl ON table_column_acl;
DROP POLICY IF EXISTS table_column_acl_write_acl ON table_column_acl;
DROP POLICY IF EXISTS table_snapshot_read_acl ON table_snapshot;
DROP POLICY IF EXISTS table_snapshot_write_acl ON table_snapshot;
DROP POLICY IF EXISTS snapshot_commit_read_acl ON snapshot_commit;
DROP POLICY IF EXISTS snapshot_commit_write_acl ON snapshot_commit;
DROP POLICY IF EXISTS table_snapshot_tag_read_acl ON table_snapshot_tag;
DROP POLICY IF EXISTS table_snapshot_tag_write_acl ON table_snapshot_tag;
DROP POLICY IF EXISTS index_shard_read_acl ON index_shard;
DROP POLICY IF EXISTS index_shard_write_acl ON index_shard;
DROP POLICY IF EXISTS index_shard_vector_insert_acl ON index_shard;
DROP POLICY IF EXISTS index_shard_vector_update_acl ON index_shard;
-- Earlier revisions also restricted DELETE; drop those policy names so
-- re-running this script leaves exactly the INSERT/UPDATE boundary.
DROP POLICY IF EXISTS index_shard_vector_delete_acl ON index_shard;
DROP POLICY IF EXISTS index_commit_read_acl ON index_commit;
DROP POLICY IF EXISTS index_commit_write_acl ON index_commit;
DROP POLICY IF EXISTS index_commit_vector_insert_acl ON index_commit;
DROP POLICY IF EXISTS index_commit_vector_update_acl ON index_commit;
DROP POLICY IF EXISTS index_commit_vector_delete_acl ON index_commit;
DROP POLICY IF EXISTS index_lease_read_acl ON index_lease;
DROP POLICY IF EXISTS index_lease_write_acl ON index_lease;
DROP POLICY IF EXISTS index_read_lease_read_acl ON index_read_lease;
DROP POLICY IF EXISTS index_read_lease_write_acl ON index_read_lease;
DROP POLICY IF EXISTS index_drop_read_acl ON index_drop;
DROP POLICY IF EXISTS index_drop_write_acl ON index_drop;
DROP POLICY IF EXISTS pg_views_read_acl ON pg.views;
DROP POLICY IF EXISTS pg_views_write_acl ON pg.views;
DROP POLICY IF EXISTS pg_schemas_read_acl ON pg.schemas;
DROP POLICY IF EXISTS pg_schemas_write_acl ON pg.schemas;
DROP POLICY IF EXISTS federation_servers_read_acl ON federation.servers;
DROP POLICY IF EXISTS federation_servers_write_acl ON federation.servers;
DROP POLICY IF EXISTS federation_foreign_tables_read_acl ON federation.foreign_tables;
DROP POLICY IF EXISTS federation_foreign_tables_write_acl ON federation.foreign_tables;
DROP POLICY IF EXISTS federation_user_mappings_access_acl ON federation.user_mappings;
DROP POLICY IF EXISTS job_queries_access_acl ON job.queries;
DROP POLICY IF EXISTS ivm_views_access_acl ON ivm.views;
DROP POLICY IF EXISTS ivm_cursors_access_acl ON ivm.cursors;
DROP POLICY IF EXISTS ivm_epochs_access_acl ON ivm.epochs;
DROP POLICY IF EXISTS ivm_states_access_acl ON ivm.states;
DROP POLICY IF EXISTS ivm_consumers_access_acl ON ivm.consumers;
DROP POLICY IF EXISTS ivm_view_commits_access_acl ON ivm.view_commits;
DROP POLICY IF EXISTS ivm_view_locks_access_acl ON ivm.view_locks;
DROP POLICY IF EXISTS ivm_view_partitions_access_acl ON ivm.view_partitions;
DROP POLICY IF EXISTS subscription_subscriptions_access_acl ON subscription.subscriptions;
DROP POLICY IF EXISTS subscription_tables_access_acl ON subscription.tables;
DROP POLICY IF EXISTS subscription_progress_access_acl ON subscription.progress;
DROP POLICY IF EXISTS subscription_mysql_state_access_acl ON subscription.mysql_state;

-- namespace
CREATE POLICY namespace_read_acl ON namespace FOR SELECT
    USING (lakesoul_namespace_privilege(namespace, current_user) <> 'none');
CREATE POLICY namespace_insert_acl ON namespace FOR INSERT
    WITH CHECK (
        (
            domain = ANY (lakesoul_current_domains(current_user))
            OR domain IN ('public', 'lake-public')
            OR pg_has_role(current_user, 'base_super_admin_role', 'member')
        )
        AND (
            creator IS NULL
            OR creator = current_user
            OR lakesoul_is_domain_admin(domain, current_user)
        )
    );
CREATE POLICY namespace_update_acl ON namespace FOR UPDATE
    USING (lakesoul_can_manage_namespace(namespace, current_user))
    WITH CHECK (lakesoul_can_manage_namespace(namespace, current_user));
CREATE POLICY namespace_delete_acl ON namespace FOR DELETE
    USING (lakesoul_can_manage_namespace(namespace, current_user));

-- table_info
CREATE POLICY table_info_read_acl ON table_info FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY table_info_insert_acl ON table_info FOR INSERT
    WITH CHECK (
        lakesoul_namespace_privilege(table_namespace, current_user) = 'rw'
        AND (
            creator = current_user
            OR lakesoul_is_domain_admin(domain, current_user)
        )
    );
CREATE POLICY table_info_update_acl ON table_info FOR UPDATE
    USING (lakesoul_can_manage_table(table_id, current_user))
    WITH CHECK (lakesoul_can_manage_table(table_id, current_user));
CREATE POLICY table_info_delete_acl ON table_info FOR DELETE
    USING (lakesoul_can_manage_table(table_id, current_user));

-- table_name_id / table_path_id. Inserts happen before table_info exists in
-- the atomic create transaction, so they are checked against the namespace.
CREATE POLICY table_name_id_read_acl ON table_name_id FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY table_name_id_insert_acl ON table_name_id FOR INSERT
    WITH CHECK (
        lakesoul_namespace_privilege(table_namespace, current_user) = 'rw'
        AND domain = ANY (lakesoul_current_domains(current_user))
    );
CREATE POLICY table_name_id_update_acl ON table_name_id FOR UPDATE
    USING (lakesoul_can_manage_table(table_id, current_user))
    WITH CHECK (lakesoul_can_manage_table(table_id, current_user));
CREATE POLICY table_name_id_delete_acl ON table_name_id FOR DELETE
    USING (lakesoul_can_manage_table(table_id, current_user));

CREATE POLICY table_path_id_read_acl ON table_path_id FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY table_path_id_insert_acl ON table_path_id FOR INSERT
    WITH CHECK (
        lakesoul_namespace_privilege(table_namespace, current_user) = 'rw'
        AND domain = ANY (lakesoul_current_domains(current_user))
    );
CREATE POLICY table_path_id_update_acl ON table_path_id FOR UPDATE
    USING (lakesoul_can_manage_table(table_id, current_user))
    WITH CHECK (lakesoul_can_manage_table(table_id, current_user));
CREATE POLICY table_path_id_delete_acl ON table_path_id FOR DELETE
    USING (lakesoul_can_manage_table(table_id, current_user));

-- partition_info / data_commit_info
CREATE POLICY partition_info_read_acl ON partition_info FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY partition_info_write_acl ON partition_info FOR ALL
    USING (lakesoul_table_privilege(table_id, current_user) = 'rw')
    WITH CHECK (lakesoul_table_privilege(table_id, current_user) = 'rw');

CREATE POLICY data_commit_info_read_acl ON data_commit_info FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY data_commit_info_write_acl ON data_commit_info FOR ALL
    USING (lakesoul_table_privilege(table_id, current_user) = 'rw')
    WITH CHECK (lakesoul_table_privilege(table_id, current_user) = 'rw');

-- The discard queue follows the table path named by the row. A writer may
-- only enqueue files that live under a table it can write; a file path
-- outside the row's own table directory is refused so a tenant cannot make
-- the cleaner delete another table's files.
CREATE POLICY discard_compressed_file_info_read_acl ON discard_compressed_file_info FOR SELECT
    USING (lakesoul_table_privilege_by_path(table_path, current_user) <> 'none');
CREATE POLICY discard_compressed_file_info_write_acl ON discard_compressed_file_info FOR ALL
    USING (
        lakesoul_table_privilege_by_path(table_path, current_user) = 'rw'
        AND (
            lakesoul_object_path(file_path) = lakesoul_object_path(table_path)
            OR left(
                   lakesoul_object_path(file_path),
                   length(lakesoul_object_path(table_path)) + 1
               ) = lakesoul_object_path(table_path) || '/'
        )
    )
    WITH CHECK (
        lakesoul_table_privilege_by_path(table_path, current_user) = 'rw'
        AND (
            lakesoul_object_path(file_path) = lakesoul_object_path(table_path)
            OR left(
                   lakesoul_object_path(file_path),
                   length(lakesoul_object_path(table_path)) + 1
               ) = lakesoul_object_path(table_path) || '/'
        )
    );

-- ACL tables: only rows for tables/namespaces the caller can see. The
-- resolver functions are SECURITY DEFINER and do not need a tenant grant, so
-- a tenant role must not be able to enumerate another domain's grants.
CREATE POLICY table_acl_read_acl ON table_acl FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY table_acl_write_acl ON table_acl FOR ALL
    USING (lakesoul_can_manage_table(table_id, current_user))
    WITH CHECK (lakesoul_can_manage_table(table_id, current_user));
CREATE POLICY namespace_acl_read_acl ON namespace_acl FOR SELECT
    USING (lakesoul_namespace_privilege(namespace, current_user) <> 'none');
CREATE POLICY namespace_acl_write_acl ON namespace_acl FOR ALL
    USING (lakesoul_can_manage_namespace(namespace, current_user))
    WITH CHECK (lakesoul_can_manage_namespace(namespace, current_user));
-- Space administrators are directory information, not a cross-domain
-- directory: a tenant sees the admins of its own and public domains only.
CREATE POLICY domain_admin_read_acl ON domain_admin FOR SELECT
    USING (domain IN ('public', 'lake-public')
           OR domain = ANY (lakesoul_current_domains(current_user))
           OR lakesoul_is_domain_admin(domain, current_user));
CREATE POLICY domain_admin_write_acl ON domain_admin FOR ALL
    USING (pg_has_role(current_user, 'base_super_admin_role', 'member'))
    WITH CHECK (pg_has_role(current_user, 'base_super_admin_role', 'member'));

-- RLS and column-grant metadata. They follow the table they describe: a user
-- who cannot see the table cannot read its policies either, and only the
-- table owner or a space admin may change them.
CREATE POLICY table_rls_read_acl ON table_rls FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY table_rls_write_acl ON table_rls FOR ALL
    USING (lakesoul_can_manage_table(table_id, current_user))
    WITH CHECK (lakesoul_can_manage_table(table_id, current_user));
CREATE POLICY row_policy_read_acl ON row_policy FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY row_policy_write_acl ON row_policy FOR ALL
    USING (lakesoul_can_manage_table(table_id, current_user))
    WITH CHECK (lakesoul_can_manage_table(table_id, current_user));
CREATE POLICY table_column_acl_read_acl ON table_column_acl FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY table_column_acl_write_acl ON table_column_acl FOR ALL
    USING (lakesoul_can_manage_table(table_id, current_user))
    WITH CHECK (lakesoul_can_manage_table(table_id, current_user));

-- Snapshots and tags follow the table they pin.
CREATE POLICY table_snapshot_read_acl ON table_snapshot FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY table_snapshot_write_acl ON table_snapshot FOR ALL
    USING (lakesoul_table_privilege(table_id, current_user) = 'rw')
    WITH CHECK (lakesoul_table_privilege(table_id, current_user) = 'rw');
CREATE POLICY snapshot_commit_read_acl ON snapshot_commit FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY snapshot_commit_write_acl ON snapshot_commit FOR ALL
    USING (lakesoul_table_privilege(table_id, current_user) = 'rw')
    WITH CHECK (lakesoul_table_privilege(table_id, current_user) = 'rw');
CREATE POLICY table_snapshot_tag_read_acl ON table_snapshot_tag FOR SELECT
    USING (lakesoul_table_privilege(table_id, current_user) <> 'none');
CREATE POLICY table_snapshot_tag_write_acl ON table_snapshot_tag FOR ALL
    USING (lakesoul_table_privilege(table_id, current_user) = 'rw')
    WITH CHECK (lakesoul_table_privilege(table_id, current_user) = 'rw');

-- Index shards are keyed by their object-store prefix. Resolve the owning
-- table from that prefix; a missing table (dropped, or an unparseable
-- fallback prefix) fails closed.
CREATE POLICY index_shard_read_acl ON index_shard FOR SELECT
    USING (lakesoul_table_privilege(
               lakesoul_index_prefix_table_id(index_prefix), current_user
           ) <> 'none');
CREATE POLICY index_shard_write_acl ON index_shard FOR ALL
    USING (lakesoul_table_privilege(
               lakesoul_index_prefix_table_id(index_prefix), current_user
           ) = 'rw')
    WITH CHECK (lakesoul_table_privilege(
                    lakesoul_index_prefix_table_id(index_prefix), current_user
                ) = 'rw');
CREATE POLICY index_commit_read_acl ON index_commit FOR SELECT
    USING (EXISTS (
        SELECT 1 FROM index_shard s
        WHERE s.shard_id = index_commit.shard_id
          AND lakesoul_table_privilege(
                  lakesoul_index_prefix_table_id(s.index_prefix), current_user
              ) <> 'none'
    ));
CREATE POLICY index_commit_write_acl ON index_commit FOR ALL
    USING (EXISTS (
        SELECT 1 FROM index_shard s
        WHERE s.shard_id = index_commit.shard_id
          AND lakesoul_table_privilege(
                  lakesoul_index_prefix_table_id(s.index_prefix), current_user
              ) = 'rw'
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM index_shard s
        WHERE s.shard_id = index_commit.shard_id
          AND lakesoul_table_privilege(
                  lakesoul_index_prefix_table_id(s.index_prefix), current_user
              ) = 'rw'
    ));

-- The index ledger tables are shared by vector and text indexes.  Tenant roles
-- own and maintain their text indexes, so the table grants above must keep
-- their INSERT/UPDATE/DELETE.  Verified vector maintenance, however, reads
-- vector commits and shards as trusted metadata: the source proof cannot
-- authenticate a ledger row that a tenant is allowed to forge or tamper with.
-- These restrictive policies keep vector-kind ledger rows service-owned while
-- leaving text-kind rows writable by the tenant that owns the table.  They
-- cover INSERT and UPDATE only: dropping a table or index removes its ledger
-- rows in the caller's tenant session, and deletion can only remove a row,
-- never forge or modify a proof-covered commit.  Roles that bypass row-level
-- security (the metadata owner and BYPASSRLS service roles) continue to
-- publish vector indexes.  The runtime guard verifies these exact policies
-- before trusting the ledger, so both statements below and the comments that
-- follow must stay in sync with `trusted_vector_ledger!` in
-- rust/lakesoul-metadata/src/index_source.rs.
CREATE POLICY index_shard_vector_insert_acl ON index_shard AS RESTRICTIVE
    FOR INSERT TO PUBLIC
    WITH CHECK (kind <> 'vector');
CREATE POLICY index_shard_vector_update_acl ON index_shard AS RESTRICTIVE
    FOR UPDATE TO PUBLIC
    USING (kind <> 'vector')
    WITH CHECK (kind <> 'vector');
CREATE POLICY index_commit_vector_insert_acl ON index_commit AS RESTRICTIVE
    FOR INSERT TO PUBLIC
    WITH CHECK (NOT EXISTS (
        SELECT 1 FROM index_shard s
        WHERE s.shard_id = index_commit.shard_id AND s.kind = 'vector'
    ));
CREATE POLICY index_commit_vector_update_acl ON index_commit AS RESTRICTIVE
    FOR UPDATE TO PUBLIC
    USING (NOT EXISTS (
        SELECT 1 FROM index_shard s
        WHERE s.shard_id = index_commit.shard_id AND s.kind = 'vector'
    ))
    WITH CHECK (NOT EXISTS (
        SELECT 1 FROM index_shard s
        WHERE s.shard_id = index_commit.shard_id AND s.kind = 'vector'
    ));
COMMENT ON POLICY index_shard_vector_insert_acl ON index_shard
    IS 'LakeSoul vector ledger security v1';
COMMENT ON POLICY index_shard_vector_update_acl ON index_shard
    IS 'LakeSoul vector ledger security v1';
COMMENT ON POLICY index_commit_vector_insert_acl ON index_commit
    IS 'LakeSoul vector ledger security v1';
COMMENT ON POLICY index_commit_vector_update_acl ON index_commit
    IS 'LakeSoul vector ledger security v1';

CREATE POLICY index_lease_read_acl ON index_lease FOR SELECT
    USING (EXISTS (
        SELECT 1 FROM index_shard s
        WHERE s.shard_id = index_lease.shard_id
          AND lakesoul_table_privilege(
                  lakesoul_index_prefix_table_id(s.index_prefix), current_user
              ) <> 'none'
    ));
CREATE POLICY index_lease_write_acl ON index_lease FOR ALL
    USING (EXISTS (
        SELECT 1 FROM index_shard s
        WHERE s.shard_id = index_lease.shard_id
          AND lakesoul_table_privilege(
                  lakesoul_index_prefix_table_id(s.index_prefix), current_user
              ) = 'rw'
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM index_shard s
        WHERE s.shard_id = index_lease.shard_id
          AND lakesoul_table_privilege(
                  lakesoul_index_prefix_table_id(s.index_prefix), current_user
              ) = 'rw'
    ));
CREATE POLICY index_read_lease_read_acl ON index_read_lease FOR SELECT
    USING (lakesoul_table_privilege(
               lakesoul_index_prefix_table_id(index_prefix), current_user
           ) <> 'none');
-- Read leases are taken by readers, not only writers: a read-only user
-- performing an index search must be able to register and release one.
CREATE POLICY index_read_lease_write_acl ON index_read_lease FOR ALL
    USING (lakesoul_table_privilege(
               lakesoul_index_prefix_table_id(index_prefix), current_user
           ) <> 'none')
    WITH CHECK (lakesoul_table_privilege(
                    lakesoul_index_prefix_table_id(index_prefix), current_user
                ) <> 'none');
CREATE POLICY index_drop_read_acl ON index_drop FOR SELECT
    USING (lakesoul_table_privilege(
               lakesoul_index_prefix_table_id(index_prefix), current_user
           ) <> 'none');
CREATE POLICY index_drop_write_acl ON index_drop FOR ALL
    USING (lakesoul_table_privilege(
               lakesoul_index_prefix_table_id(index_prefix), current_user
           ) = 'rw')
    WITH CHECK (lakesoul_table_privilege(
                    lakesoul_index_prefix_table_id(index_prefix), current_user
                ) = 'rw');

-- PostgreSQL-only views and schemas follow their namespace.
CREATE POLICY pg_views_read_acl ON pg.views FOR SELECT
    USING (lakesoul_namespace_privilege(view_namespace, current_user) <> 'none');
CREATE POLICY pg_views_write_acl ON pg.views FOR ALL
    USING (lakesoul_namespace_privilege(view_namespace, current_user) = 'rw'
           AND (creator = current_user
                OR lakesoul_is_domain_admin(domain, current_user)))
    WITH CHECK (lakesoul_namespace_privilege(view_namespace, current_user) = 'rw'
                AND (creator = current_user
                     OR lakesoul_is_domain_admin(domain, current_user)));
CREATE POLICY pg_schemas_read_acl ON pg.schemas FOR SELECT
    USING (lakesoul_namespace_privilege(schema_namespace, current_user) <> 'none');
CREATE POLICY pg_schemas_write_acl ON pg.schemas FOR ALL
    USING (lakesoul_namespace_privilege(schema_namespace, current_user) = 'rw'
           AND (creator = current_user
                OR lakesoul_is_domain_admin(domain, current_user)))
    WITH CHECK (lakesoul_namespace_privilege(schema_namespace, current_user) = 'rw'
                AND (creator = current_user
                     OR lakesoul_is_domain_admin(domain, current_user)));

-- Federation servers and foreign tables follow their domain. Public objects
-- are readable by every domain; writes stay with the creator or a space
-- administrator.
CREATE POLICY federation_servers_read_acl ON federation.servers FOR SELECT
    USING (domain IN ('public', 'lake-public')
           OR domain = ANY (lakesoul_current_domains(current_user)));
CREATE POLICY federation_servers_write_acl ON federation.servers FOR ALL
    USING (
        (domain IN ('public', 'lake-public')
         OR domain = ANY (lakesoul_current_domains(current_user)))
        AND (creator = current_user
             OR lakesoul_is_domain_admin(domain, current_user))
    )
    WITH CHECK (
        (domain IN ('public', 'lake-public')
         OR domain = ANY (lakesoul_current_domains(current_user)))
        AND (creator = current_user
             OR lakesoul_is_domain_admin(domain, current_user))
    );
CREATE POLICY federation_foreign_tables_read_acl ON federation.foreign_tables FOR SELECT
    USING (domain IN ('public', 'lake-public')
           OR domain = ANY (lakesoul_current_domains(current_user)));
CREATE POLICY federation_foreign_tables_write_acl ON federation.foreign_tables FOR ALL
    USING (
        (domain IN ('public', 'lake-public')
         OR domain = ANY (lakesoul_current_domains(current_user)))
        AND (creator = current_user
             OR lakesoul_is_domain_admin(domain, current_user))
    )
    WITH CHECK (
        (domain IN ('public', 'lake-public')
         OR domain = ANY (lakesoul_current_domains(current_user)))
        AND (creator = current_user
             OR lakesoul_is_domain_admin(domain, current_user))
    );

-- A user mapping holds credentials. Only its own user (or a space
-- administrator of the server's domain) may see or change it.
CREATE POLICY federation_user_mappings_access_acl ON federation.user_mappings FOR ALL
    USING (EXISTS (
        SELECT 1 FROM federation.servers s
        WHERE s.server_name = federation.user_mappings.server_name
          AND (s.domain IN ('public', 'lake-public')
               OR s.domain = ANY (lakesoul_current_domains(current_user)))
          AND (federation.user_mappings.pg_user = current_user
               OR lakesoul_is_domain_admin(s.domain, current_user))
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM federation.servers s
        WHERE s.server_name = federation.user_mappings.server_name
          AND (s.domain IN ('public', 'lake-public')
               OR s.domain = ANY (lakesoul_current_domains(current_user)))
          AND (federation.user_mappings.pg_user = current_user
               OR lakesoul_is_domain_admin(s.domain, current_user))
    ));

-- Detached jobs are private to their submitter and to space administrators
-- of the job's domain.
CREATE POLICY job_queries_access_acl ON job.queries FOR ALL
    USING (
        (user_name = current_user
         AND (domain = ''
              OR domain = ANY (lakesoul_current_domains(current_user))))
        OR (domain <> '' AND lakesoul_is_domain_admin(domain, current_user))
    )
    WITH CHECK (
        (user_name = current_user
         AND (domain = ''
              OR domain = ANY (lakesoul_current_domains(current_user))))
        OR (domain <> '' AND lakesoul_is_domain_admin(domain, current_user))
    );

-- IVM state is internal to the view's target table. Only a user who can
-- write the target (its owner or a granted writer) may see the view's
-- cursors, epochs and state bindings.
CREATE POLICY ivm_views_access_acl ON ivm.views FOR ALL
    USING (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw')
    WITH CHECK (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw');
CREATE POLICY ivm_cursors_access_acl ON ivm.cursors FOR ALL
    USING (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw')
    WITH CHECK (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw');
CREATE POLICY ivm_epochs_access_acl ON ivm.epochs FOR ALL
    USING (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw')
    WITH CHECK (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw');
CREATE POLICY ivm_states_access_acl ON ivm.states FOR ALL
    USING (lakesoul_table_privilege(table_id, current_user) = 'rw')
    WITH CHECK (lakesoul_table_privilege(table_id, current_user) = 'rw');
CREATE POLICY ivm_consumers_access_acl ON ivm.consumers FOR ALL
    USING (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw')
    WITH CHECK (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw');
CREATE POLICY ivm_view_commits_access_acl ON ivm.view_commits FOR ALL
    USING (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw')
    WITH CHECK (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw');
CREATE POLICY ivm_view_locks_access_acl ON ivm.view_locks FOR ALL
    USING (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw')
    WITH CHECK (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw');
CREATE POLICY ivm_view_partitions_access_acl ON ivm.view_partitions FOR ALL
    USING (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw')
    WITH CHECK (lakesoul_ivm_view_privilege(view_id, current_user) = 'rw');

-- A subscription is visible when its owner can write every target table.
-- The per-target rows stay visible for the targets the user can write.
CREATE POLICY subscription_tables_access_acl ON subscription.tables FOR ALL
    USING (coalesce(
               lakesoul_table_privilege(target_table_id, current_user), 'none'
           ) = 'rw')
    WITH CHECK (coalesce(
                    lakesoul_table_privilege(target_table_id, current_user), 'none'
                ) = 'rw');
CREATE POLICY subscription_subscriptions_access_acl ON subscription.subscriptions FOR ALL
    USING (lakesoul_subscription_privilege(subscription_id, current_user) = 'rw')
    WITH CHECK (lakesoul_subscription_privilege(subscription_id, current_user) = 'rw');
CREATE POLICY subscription_progress_access_acl ON subscription.progress FOR ALL
    USING (lakesoul_subscription_privilege(subscription_id, current_user) = 'rw')
    WITH CHECK (lakesoul_subscription_privilege(subscription_id, current_user) = 'rw');
CREATE POLICY subscription_mysql_state_access_acl ON subscription.mysql_state FOR ALL
    USING (lakesoul_subscription_privilege(subscription_id, current_user) = 'rw')
    WITH CHECK (lakesoul_subscription_privilege(subscription_id, current_user) = 'rw');

-- create table if not exists casbin_rule
-- (
--     id    integer default nextval('casbin_sequence'::regclass) not null
--     primary key,
--     ptype varchar(100)                                         not null,
--     v0    varchar(100),
--     v1    varchar(100),
--     v2    varchar(100),
--     v3    varchar(100),
--     v4    varchar(100),
--     v5    varchar(100)
-- );
DO
$$
    BEGIN
        IF (select count(*) from information_schema.tables where table_name = 'casbin_rule') = 0
        THEN
            CREATE SEQUENCE IF NOT EXISTS CASBIN_SEQUENCE START 1;
            CREATE TABLE IF NOT EXISTS casbin_rule
            (
                id    int          NOT NULL PRIMARY KEY default nextval('CASBIN_SEQUENCE'::regclass),
                ptype VARCHAR(100) NOT NULL,
                v0    VARCHAR(100),
                v1    VARCHAR(100),
                v2    VARCHAR(100),
                v3    VARCHAR(100),
                v4    VARCHAR(100),
                v5    VARCHAR(100)
            );
            CREATE POLICY read_policy ON casbin_rule FOR SELECT
                USING (
                    (ptype = 'g' AND v0 = current_user AND v1 IN (SELECT rolname
                                                                  FROM pg_roles
                                                                  WHERE pg_has_role(current_user, oid, 'member')))
                    OR
                    (ptype = 'p' AND v0 IN (SELECT rolname
                                            FROM pg_roles
                                            WHERE pg_has_role(current_user, oid, 'member'))));
            CREATE POLICY update_policy ON casbin_rule FOR UPDATE
                USING (
                    (ptype = 'g' AND v0 = current_user
                        AND concat(v1, '_admins') IN (SELECT rolname
                                                      FROM pg_roles
                                                      WHERE pg_has_role(current_user, oid, 'member')))
                    OR
                    (ptype = 'p'
                        AND concat(v0, '_admins') IN (SELECT rolname
                                                      FROM pg_roles
                                                      WHERE pg_has_role(current_user, oid, 'member'))));
            CREATE POLICY insert_policy ON casbin_rule FOR INSERT
                WITH CHECK (
                    (ptype = 'g' AND v0 = current_user
                        AND concat(v1, '_admins') IN (SELECT rolname
                                                      FROM pg_roles
                                                      WHERE pg_has_role(current_user, oid, 'member')))
                    OR
                    (ptype = 'p'
                        AND concat(v0, '_admins') IN (SELECT rolname
                                                      FROM pg_roles
                                                      WHERE pg_has_role(current_user, oid, 'member'))));
            CREATE POLICY delete_policy ON casbin_rule FOR DELETE
                USING (
                    (ptype = 'g' AND v0 = current_user
                        AND concat(v1, '_admins') IN (SELECT rolname
                                                      FROM pg_roles
                                                      WHERE pg_has_role(current_user, oid, 'member')))
                    OR
                    (ptype = 'p'
                        AND concat(v0, '_admins') IN (SELECT rolname
                                                      FROM pg_roles
                                                      WHERE pg_has_role(current_user, oid, 'member'))));
        END IF;
    END
$$;

CREATE INDEX CONCURRENTLY IF NOT EXISTS casbin_rule_ptype_index ON casbin_rule (ptype);
CREATE INDEX CONCURRENTLY IF NOT EXISTS casbin_rule_v0_index ON casbin_rule (v0);
CREATE INDEX CONCURRENTLY IF NOT EXISTS casbin_rule_v1_index ON casbin_rule (v1);



INSERT INTO global_config
VALUES ('lakesoul.authz.enabled', 'true')
ON CONFLICT (key) DO UPDATE SET value = 'true';

INSERT INTO global_config
VALUES ('lakesoul.authz.casbin.model', '[request_definition]
r = sub, dom, obj, act

[policy_definition]
p = sub, dom, obj, act

[role_definition]
g = _, _, _

[policy_effect]
e = some(where (p.eft == allow))

[matchers]
m = g(r.sub, p.sub, r.dom) && r.dom == p.dom && r.obj == p.obj && r.act == p.act')
ON CONFLICT (key) DO UPDATE SET value = '[request_definition]
r = sub, dom, obj, act

[policy_definition]
p = sub, dom, obj, act

[role_definition]
g = _, _, _

[policy_effect]
e = some(where (p.eft == allow))

[matchers]
m = g(r.sub, p.sub, r.dom) && r.dom == p.dom && r.obj == p.obj && r.act == p.act';

DO
$$
    BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'base_user_role') THEN
            CREATE ROLE base_super_admin_role WITH BYPASSRLS CREATEROLE;
            CREATE ROLE base_admin_role;
            CREATE ROLE base_user_role;
        END IF;
    END
$$;

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO base_super_admin_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO base_admin_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO base_user_role;
-- The vector GC registry contains owner/table paths and is also the permanent
-- non-resurrection fence. It is deliberately not a tenant-facing catalog: only
-- its metadata-table owner (or a service role with equivalent ownership) may
-- read or mutate it. This includes base_super_admin_role despite BYPASSRLS.
REVOKE ALL PRIVILEGES ON TABLE public.vector_gc_object_registry
    FROM PUBLIC, base_super_admin_role, base_admin_role, base_user_role;
-- public.text_maintenance_queue is the internal per-column text maintenance
-- queue in the 4.1 metadata schema (V4000001). It is not a tenant-facing
-- catalog: only the metadata-table owner (or a service role with equivalent
-- ownership) may read or mutate it. An RBAC-first rollout runs this script
-- while the table does not exist yet; the 4.1 migration later creates the
-- table after the blanket ALL TABLES grants, so it starts owner-only. Only
-- revoke when present.
DO
$text_queue_owner_only$
    BEGIN
        IF EXISTS (
            SELECT 1
              FROM pg_catalog.pg_class c
             WHERE c.oid = pg_catalog.to_regclass('public.text_maintenance_queue')
               AND c.relkind IN ('r', 'p')
        ) THEN
            REVOKE ALL PRIVILEGES ON TABLE public.text_maintenance_queue
                FROM PUBLIC, base_super_admin_role, base_admin_role, base_user_role;
        END IF;
    END
$text_queue_owner_only$;
-- Index ledger tables are shared by vector and text indexes. Tenant roles
-- keep their table grants because a tenant owns and explicitly builds the text
-- index of its own tables; the restrictive vector-ledger policies above keep
-- vector-kind ledger rows service-owned instead of revoking the shared table
-- privileges.  Never blanket-REVOKE DML here: that would break explicit
-- text-index maintenance for base_admin_role/base_user_role in multi-tenant
-- deployments.  Automatic text catch-up uses the separate owner-only
-- text_maintenance_queue above, not these tenant ledger grants.
--
-- Explicit text-index maintenance runs in the caller's tenant session, so
-- tenants also need the ledger ID sequences.  Sequence USAGE cannot bypass the
-- restrictive policies: tenant INSERTs that do target vector rows are still
-- rejected.
GRANT USAGE, SELECT ON SEQUENCE index_shard_shard_id_seq, index_commit_commit_id_seq
    TO base_super_admin_role, base_admin_role, base_user_role;

-- admins are not allowed to modify global_config table
REVOKE INSERT, UPDATE, DELETE ON TABLE global_config FROM base_admin_role;

-- Users may create/delete their own namespaces in their domain; the ACL RLS
-- policies decide which namespace rows they can create or modify. They still
-- cannot touch global_config or casbin_rule.
REVOKE INSERT, UPDATE, DELETE ON TABLE global_config FROM base_user_role;
REVOKE INSERT, UPDATE, DELETE ON TABLE casbin_rule FROM base_user_role;

-- The user directory is a service-owned catalog; tenant metadata users may
-- use their own PG role but must not enumerate or modify other users.
REVOKE ALL ON TABLE domain_user, lakesoul_user FROM base_admin_role, base_user_role;
REVOKE INSERT, UPDATE, DELETE ON TABLE domain FROM base_admin_role, base_user_role;

GRANT SELECT ON TABLE table_acl TO base_super_admin_role, base_admin_role, base_user_role;
GRANT SELECT ON TABLE namespace_acl TO base_super_admin_role, base_admin_role, base_user_role;
GRANT SELECT ON TABLE domain_admin TO base_super_admin_role, base_admin_role, base_user_role;
GRANT SELECT ON TABLE table_rls TO base_super_admin_role, base_admin_role, base_user_role;
GRANT SELECT ON TABLE row_policy TO base_super_admin_role, base_admin_role, base_user_role;
GRANT SELECT ON TABLE table_column_acl TO base_super_admin_role, base_admin_role, base_user_role;

-- PostgreSQL front-end views and schemas are metadata, not data. A direct
-- client may read the rows its namespace ACL exposes; only the pg-wire
-- service (the table owner) writes them.
GRANT USAGE ON SCHEMA pg TO base_super_admin_role, base_admin_role, base_user_role;
GRANT SELECT ON TABLE pg.views TO base_super_admin_role, base_admin_role, base_user_role;
GRANT SELECT ON TABLE pg.schemas TO base_super_admin_role, base_admin_role, base_user_role;

GRANT EXECUTE ON FUNCTION lakesoul_current_domains(TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_is_domain_admin(TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_user_is_role(TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_table_privilege_for_domains(TEXT, TEXT, TEXT[]) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_effective_table_privilege_for_domains(TEXT, TEXT, TEXT[]) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_table_privilege(TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_table_privilege(TEXT, TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_table_privilege_by_path(TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_table_privilege_by_path(TEXT, TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_table_privilege_by_prefix(TEXT, TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_user_globally_bypasses_rls(TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_domain_user_bypasses_rls(TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_direct_access_restricted_by_path(TEXT, TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_normalized_path(TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_object_path(TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_index_prefix_table_id(TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_namespace_privilege(TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_namespace_privilege_for_domains(TEXT, TEXT, TEXT[]) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_can_manage_table(TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_can_manage_namespace(TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_ivm_view_privilege(TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;
GRANT EXECUTE ON FUNCTION lakesoul_subscription_privilege(TEXT, TEXT) TO base_super_admin_role, base_admin_role, base_user_role;

-- ACL tables and creator columns are part of the core metadata schema.
