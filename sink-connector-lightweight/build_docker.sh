#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
./check.sh
today_date=$(date +%F)
image="clickhouse_debezium_embedded:$today_date"
target="harbor.ivocap.com/qti/$image"
scripts/build-image.sh "$image"
docker tag "$image" "$target"
docker push "$target"
