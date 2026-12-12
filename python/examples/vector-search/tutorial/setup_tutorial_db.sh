#!/usr/bin/env bash
# 初始化/升级 LakeSoul 向量教程使用的元数据库。
#
# 用法（连接信息走标准 PG 环境变量，或直接给参数）：
#   PGHOST=127.0.0.1 PGPORT=5432 PGUSER=lakesoul_test PGPASSWORD=... \
#     ./setup_tutorial_db.sh lakesoul_tutorial
#
# 说明：
#   - 依次执行 script/meta_init.sql 与 script/metadata-migrations/V400000*.sql；
#   - 已存在的对象使用 IF NOT EXISTS，重复执行是安全的；
#   - 完成后脚本会打印需要的 LAKESOUL_PG_* 导出语句。
set -euo pipefail

DB="${1:-lakesoul_tutorial}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
PGHOST="${PGHOST:-127.0.0.1}"
PGPORT="${PGPORT:-5432}"
PGUSER="${PGUSER:-lakesoul_test}"
export PGHOST PGPORT PGUSER

if ! command -v psql >/dev/null 2>&1; then
  echo "ERROR: 找不到 psql，请先安装 PostgreSQL 客户端（或改用 docker exec 手动执行）。" >&2
  exit 1
fi

echo "== 初始化数据库 ${DB} @ ${PGHOST}:${PGPORT} =="
psql -d postgres -tAc "select 1 from pg_database where datname='${DB}'" | grep -q 1 \
  || psql -d postgres -c "create database ${DB}"

psql -d "${DB}" -v ON_ERROR_STOP=0 -f "${REPO_ROOT}/script/meta_init.sql" >/tmp/meta_init.log 2>&1 || true
for f in "${REPO_ROOT}"/script/metadata-migrations/V400000*.sql; do
  echo "apply $(basename "$f")"
  psql -d "${DB}" -v ON_ERROR_STOP=0 -f "$f" >/dev/null 2>&1 || true
done

psql -d "${DB}" -tAc "select count(*) from information_schema.columns
  where table_name='index_commit' and column_name='covered_files'" | grep -q 1 \
  && echo "OK: schema 已就绪（index_commit.covered_files 存在）" \
  || { echo "ERROR: schema 不完整，请查看 /tmp/meta_init.log" >&2; exit 1; }

cat <<EOF

把下面几行加入 shell（或写进 ~/.bashrc / notebook 的第一个 cell）：

export LAKESOUL_PG_URL='jdbc:postgresql://${PGHOST}:${PGPORT}/${DB}?stringtype=unspecified'
export LAKESOUL_PG_USERNAME='${PGUSER}'
export LAKESOUL_PG_PASSWORD='<你的密码>'

然后重启 Jupyter kernel 并 Run All。
EOF
