#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
if docker compose version >/dev/null 2>&1; then
    exec docker compose down --remove-orphans --volumes
fi
exec docker-compose down --remove-orphans --volumes
