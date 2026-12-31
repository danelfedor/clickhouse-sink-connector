#!/usr/bin/env bash
# No deployment or registry login. Only --local connects to an existing database.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
mode=${1:---unit}
case "$mode" in
    --unit|--docker|--full|--local) ;;
    *) echo "Usage: ./check.sh [--unit|--docker|--full|--local]" >&2; exit 2 ;;
esac

source scripts/toolchain.sh
for command in mvn javac go python3 git; do
    command -v "$command" >/dev/null || { echo "Missing dependency: $command" >&2; exit 1; }
done
if [[ $(javac -version) != "javac 21"* ]]; then
    echo "Set JAVA_HOME to a JDK 21 installation" >&2
    exit 1
fi
if [[ $mode == --local ]]; then
    : "${CLICKHOUSE_PASSWORD:?Set CLICKHOUSE_PASSWORD for the local ClickHouse test}"
    # Pass credentials only to the database check, never to build plugins.
    ch_password=$CLICKHOUSE_PASSWORD
    mysql_password=${MYSQL_PASSWORD:-}
    unset CLICKHOUSE_PASSWORD MYSQL_PASSWORD
fi

echo "Checking shell and Python syntax"
git ls-files -z --cached --others --exclude-standard -- '*.sh' | xargs -0 -n 1 bash -n
python3 - <<'PY'
import os
from pathlib import Path
import subprocess

files = subprocess.check_output(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.py"])
for name in filter(None, files.split(b"\0")):
    path = Path(os.fsdecode(name))
    compile(path.read_bytes(), str(path), "exec")
PY
(cd sink-connector/python && python3 -m unittest discover -s db_compare/tests -p '*_test.py')
python3 -m unittest discover -s scripts -p "test_*.py"
(cd sink-connector-client && go test ./... && go vet ./...)

maven=(mvn -B -ntp)
kafka=()
lightweight=()
if [[ $mode == --unit || $mode == --local ]]; then
    kafka+=('-Dtest=*Test,!DBMetadataTest,!DbKafkaOffsetWriterTest,!DbWriterTest,!ClickHouseCreateDatabaseTest')
else
    # docker-java in the pinned Testcontainers versions predates Docker 29.
    api=$(docker version --format '{{.Server.MinAPIVersion}}')
    if [[ $api == 1.* && ${api#1.} -ge 44 ]]; then
        maven+=("-Dapi.version=$api")
    fi
fi
if [[ $mode != --full ]]; then
    lightweight+=('-Dtest=*Test,!MySQLGenerateColumnsTest,!SinkConnectorClientRestAPITest')
fi
if [[ $mode == --local || -n ${DEBEZIUM_DIR:-} ]]; then
    export DEBEZIUM_DIR="${DEBEZIUM_DIR:-$PWD/../debezium}"
    scripts/build-local-debezium.sh
    maven+=("-Ddebezium.custom.version=3.0.0.Final-local")
fi
echo "Checking Kafka connector ($mode)"
"${maven[@]}" -f sink-connector/pom.xml clean install "${kafka[@]}"
echo "Checking lightweight connector ($mode)"
"${maven[@]}" -f sink-connector-lightweight/pom.xml clean package "${lightweight[@]}"

if [[ -n ${DEBEZIUM_DIR:-} ]]; then
    jars=(sink-connector-lightweight/target/clickhouse-debezium-embedded-*.jar)
    python3 scripts/verify-package.py "${jars[@]}"
fi
if [[ $mode == --local ]]; then
    CLICKHOUSE_PASSWORD="$ch_password" MYSQL_PASSWORD="$mysql_password" \
        java -cp "${jars[0]}" scripts/LocalClickHouseCheck.java
    if [[ -n ${CLICKHOUSE_REPLICA_HTTP_PORT:-} ]]; then
        CLICKHOUSE_PASSWORD="$ch_password" java -cp "${jars[0]}" scripts/ReplicatedClickHouseCheck.java
    fi
fi
