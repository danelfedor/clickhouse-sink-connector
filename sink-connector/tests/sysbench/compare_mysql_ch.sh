#!/usr/bin/env bash
set -euo pipefail
columns='id,k,c,pad'
if [[ ${1:-} == bulk_insert ]]; then
    columns='id,k'
fi
where='_sign > 0'
if [[ ${NEW_RMT:-false} == true ]]; then
    where='is_deleted = 0'
fi
docker exec clickhouse clickhouse-client -uroot --password root \
    --query "SELECT $columns FROM test.sbtest1 FINAL WHERE $where ORDER BY id FORMAT TSV" >CH.tsv
docker exec mysql-master mysql -uroot -proot -B -N \
    -e "SELECT $columns FROM sbtest.sbtest1 ORDER BY id" >MySQL.tsv
diff --strip-trailing-cr MySQL.tsv CH.tsv
