#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export SINK_VERSION="${1:-latest}"
./stop-docker-compose.sh
if docker compose version >/dev/null 2>&1; then
    exec docker compose up --remove-orphans --force-recreate --renew-anon-volumes
fi
exec docker-compose up --remove-orphans --force-recreate --renew-anon-volumes
