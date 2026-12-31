#!/usr/bin/env bash
# Compare all source tables, or the named subset, against the live ClickHouse rows.
set -euo pipefail
export LC_ALL=C
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../python" && pwd)
export PYTHONPATH="$root${PYTHONPATH:+:$PYTHONPATH}"
mysql_db=${MYSQL_DATABASE:-${1:?source database required}}
ch_db=${CLICKHOUSE_DATABASE:-${2:?target database required}}
shift 2
export MYSQL_PASSWORD=${MYSQL_PASSWORD-root} CLICKHOUSE_PASSWORD=${CLICKHOUSE_PASSWORD-root}
work=$(mktemp -d)
work=$(cd "$work" && pwd)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
selection=(--tables_regex "${TABLES_REGEX:-.*}")
if (( $# )); then
    selection=(--tables "$@")
fi
python3 -m db_compare.mysql_table_checksum --mysql_host "${MYSQL_HOST:-localhost}" \
    --mysql_port "${MYSQL_PORT:-3306}" --mysql_user "${MYSQL_USER:-root}" \
    --mysql_database "$mysql_db" "${selection[@]}" --json_rows

if (( $# == 0 )); then
    shopt -s nullglob
    for file in out.*.mysql.txt; do
        name=${file#out.}
        set -- "$@" "${name%.mysql.txt}"
    done
fi
if (( $# == 0 )); then
    echo "No MySQL tables selected in $mysql_db" >&2
    exit 1
fi

for name in "$@"; do
    src="out.$name.mysql.txt"
    if [[ ! -f "$src" ]]; then
        echo "Missing MySQL output for $mysql_db.$name" >&2
        exit 1
    fi
    # The DDL listener lowercases destination table names.
    target=${name,,}
    python3 -m db_compare.clickhouse_table_checksum --clickhouse_host "${CLICKHOUSE_HOST:-localhost}" \
        --clickhouse_port "${CLICKHOUSE_PORT:-9000}" --clickhouse_user "${CLICKHOUSE_USER:-root}" \
        --clickhouse_database "$ch_db" --no_wc --tables_regex "$target" --json_rows
    echo "Comparing $mysql_db.$name with $ch_db.$target"
    sort -- "$src" > mysql.sorted
    sort -- "out.$target.ch.txt" > ch.sorted
    diff -q mysql.sorted ch.sorted
done
