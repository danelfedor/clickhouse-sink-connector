#!/usr/bin/env bash
# Build an image from the packaged lightweight JAR without publishing it.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/toolchain.sh
image=${1:?provide a local image tag}
jars=(sink-connector-lightweight/target/clickhouse-debezium-embedded-*.jar)
if (( ${#jars[@]} != 1 )) || [[ ! -s ${jars[0]} ]]; then
    echo "Expected one lightweight JAR. Run ./check.sh first." >&2
    exit 1
fi
if [[ -n ${DEBEZIUM_DIR:-} ]]; then
    python3 scripts/verify-package.py "${jars[0]}"
fi

# Both COPY instructions use repository-relative paths. Leave the tracked CLI binary untouched.
context=$(mktemp -d)
trap 'rm -rf -- "$context"' EXIT
context=$(cd "$context" && pwd)
mkdir -p "$context/sink-connector-client" "$context/sink-connector-lightweight/target"
cp "${jars[0]}" "$context/sink-connector-lightweight/target/"
(cd sink-connector-client && CGO_ENABLED=0 GOOS=linux go build -o "$context/sink-connector-client/sink-connector-client" .)
docker build -f sink-connector-lightweight/Dockerfile -t "$image" "$context"
