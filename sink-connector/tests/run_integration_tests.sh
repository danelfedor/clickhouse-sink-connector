#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
python3 -m pip install -r ../python/requirements.txt
(cd ../deploy/docker && ./start-docker-compose.sh "${1:-$(date +%F)}") &
compose_pid=$!
sleep 30
if ! kill -0 "$compose_pid" 2>/dev/null; then
    wait "$compose_pid"
    echo "Compose exited before the tests started" >&2
    exit 1
fi

(cd ../deploy && ./configure_datatypes.sh)
sleep 15
./diff_datatypes_data.sh
(cd ../deploy && ./sink-delete.sh datatypes && bash ./configure_menagerie.sh)
sleep 15
./diff_menagerie_data.sh
