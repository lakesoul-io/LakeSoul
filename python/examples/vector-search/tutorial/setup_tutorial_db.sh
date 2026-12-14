#!/usr/bin/env bash
# 初始化或升级 LakeSoul 向量教程使用的元数据库。
#
#   PGHOST=127.0.0.1 PGPORT=5432 PGUSER=lakesoul_test PGPASSWORD=... \
#     ./setup_tutorial_db.sh lakesoul_tutorial
set -euo pipefail

TUTORIAL_DB="${1:-lakesoul_tutorial}"
# The printed JDBC URL is also consumed by the Rust metadata client, which
# uses its database path directly as a libpq database name.
if [[ ! "$TUTORIAL_DB" =~ ^[a-zA-Z0-9_.-]{1,63}$ ]]; then
  echo 'ERROR: 教程数据库名须为 1–63 个字母、数字、下划线、点或连字符。' >&2
  exit 1
fi
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
export PGHOST="${PGHOST:-127.0.0.1}"
export PGPORT="${PGPORT:-5432}"
export PGUSER="${PGUSER:-lakesoul_test}"

for tool in psql python3; do
  if ! command -v "$tool" >/dev/null; then
    printf 'ERROR: 找不到 %s，请先安装后重试。\n' "$tool" >&2
    exit 1
  fi
done

# Use libpq variables for authentication, keeping the password out of the URL.
# Use a TCP host, as the Rust metadata client expects a host and port.
tutorial_host="$PGHOST"
if [[ "$tutorial_host" == *:* && "$tutorial_host" != \[*\] ]]; then
  tutorial_host="[$tutorial_host]"
fi
TUTORIAL_PG_URL="postgresql://$tutorial_host:$PGPORT/$TUTORIAL_DB"

psql_cmd=(psql -X --set=ON_ERROR_STOP=1)
printf '== 初始化数据库 %s @ %s:%s ==\n' "$TUTORIAL_DB" "$PGHOST" "$PGPORT"
if ! "${psql_cmd[@]}" --dbname=postgres --set="tutorial_db=$TUTORIAL_DB" <<'SQL'
SELECT format('CREATE DATABASE %I', :'tutorial_db')
WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = :'tutorial_db')
\gexec
SQL
then
  echo 'ERROR: 无法连接 PostgreSQL 或创建教程数据库，请检查连接信息和权限。' >&2
  exit 1
fi

# meta_init.sql is for fresh installations. Reapplying it to a populated
# database can reset vector metadata that the migration runner already tracks.
if ! initialized=$("${psql_cmd[@]}" --dbname="$TUTORIAL_PG_URL" -Atc \
  "SELECT pg_catalog.to_regclass('public.table_info') IS NOT NULL"); then
  echo 'ERROR: 无法检查教程数据库的初始 schema。' >&2
  exit 1
fi
if [[ "$initialized" == f ]]; then
  if ! "${psql_cmd[@]}" --dbname="$TUTORIAL_PG_URL" --quiet --file="$REPO_ROOT/script/meta_init.sql"; then
    echo 'ERROR: meta_init.sql 初始化失败，请根据上方 PostgreSQL 错误修复后重试。' >&2
    exit 1
  fi
fi
if ! python3 "$REPO_ROOT/script/metadata_migrate.py" migrate --database-url "$TUTORIAL_PG_URL"; then
  echo 'ERROR: 元数据迁移失败，请根据上方错误检查 schema 和迁移记录。' >&2
  exit 1
fi

if ! "${psql_cmd[@]}" --dbname="$TUTORIAL_PG_URL" --quiet <<'SQL'
DO $tutorial_check$
DECLARE
  missing text;
BEGIN
  SELECT string_agg(object, ', ' ORDER BY object) INTO missing
  FROM (VALUES
    ('public.index_source_snapshot', to_regclass('public.index_source_snapshot') IS NOT NULL),
    ('public.maintenance_queue', to_regclass('public.maintenance_queue') IS NOT NULL),
    ('public.vector_gc_object_registry', to_regclass('public.vector_gc_object_registry') IS NOT NULL),
    ('public.vector_gc_commit_guard()', to_regprocedure('public.vector_gc_commit_guard()') IS NOT NULL),
    ('public.vector_gc_registry_guard()', to_regprocedure('public.vector_gc_registry_guard()') IS NOT NULL),
    ('public.vector_gc_lease_guard()', to_regprocedure('public.vector_gc_lease_guard()') IS NOT NULL),
    ('public.index_commit.covered_files', EXISTS (
      SELECT 1 FROM pg_catalog.pg_attribute
      WHERE attrelid = to_regclass('public.index_commit')
        AND attname = 'covered_files' AND NOT attisdropped
    ))
  ) AS required(object, installed)
  WHERE NOT installed;
  IF missing IS NOT NULL THEN
    RAISE EXCEPTION 'vector metadata schema is incomplete: %', missing;
  END IF;

  SELECT string_agg(required.name, ', ' ORDER BY required.name) INTO missing
  FROM (VALUES
    ('vector_gc_register_commit_refs', 'public.index_commit', 'public.vector_gc_commit_guard()'),
    ('vector_gc_registry_lifecycle', 'public.vector_gc_object_registry', 'public.vector_gc_registry_guard()'),
    ('vector_gc_index_lease_fence', 'public.index_lease', 'public.vector_gc_lease_guard()')
  ) AS required(name, relation, routine)
  WHERE NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_trigger AS trigger
    WHERE trigger.tgrelid = to_regclass(required.relation)
      AND trigger.tgname = required.name
      AND trigger.tgfoid = to_regprocedure(required.routine)
      AND trigger.tgenabled = 'O' AND NOT trigger.tgisinternal
  );
  IF missing IS NOT NULL THEN
    RAISE EXCEPTION 'vector GC triggers are missing or disabled: %', missing;
  END IF;

  SELECT string_agg(required.relation, ', ' ORDER BY required.relation) INTO missing
  FROM (VALUES ('public.index_source_snapshot'), ('public.maintenance_queue')) AS required(relation)
  WHERE NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_class AS relation
    JOIN pg_catalog.pg_policy AS policy ON policy.polrelid = relation.oid
    WHERE relation.oid = to_regclass(required.relation) AND relation.relrowsecurity
      AND policy.polname = 'vector_metadata_read' AND policy.polcmd = 'r'
  );
  IF missing IS NOT NULL THEN
    RAISE EXCEPTION 'vector metadata RLS policy is missing or disabled on: %', missing;
  END IF;
END;
$tutorial_check$;
SQL
then
  echo 'ERROR: 向量元数据 schema 校验失败，请根据上方缺失对象修复元数据库。' >&2
  exit 1
fi

printf '%s\n\n' 'OK: 向量元数据 schema 已就绪。'
printf '%s\n\n' '在 shell 或 notebook 中设置以下环境变量，然后重启 Jupyter kernel。'
printf 'export LAKESOUL_PG_URL=%q\n' "jdbc:$TUTORIAL_PG_URL?stringtype=unspecified"
printf 'export LAKESOUL_PG_USERNAME=%q\n' "$PGUSER"
printf '%s\n' "export LAKESOUL_PG_PASSWORD='<你的密码>'"
