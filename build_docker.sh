#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
./check.sh --docker
today_date=$(date +%F)
image="clickhouse_debezium_embedded:$today_date"
target="registry.gitlab.com/altinity-public/container-images/$image"
scripts/build-image.sh "$image"
docker login registry.gitlab.com
docker tag "$image" "$target"
docker push "$target"
