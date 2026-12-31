#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
source "$root/scripts/toolchain.sh"
fork=$(cd "${DEBEZIUM_DIR:-$root/../debezium}" && pwd)
version=3.0.0.Final
modules=(debezium-connector-binlog debezium-storage/debezium-storage-jdbc)
(
    cd "$fork"
    ./mvnw -B -ntp -pl "${modules[0]},${modules[1]}" -DskipITs -Ddocker.skip=true -Dformat.skip=true clean package
)
# Separate coordinates keep the upstream release in the Maven cache intact.
for module in "${modules[@]}"; do
    artifact=${module##*/}
    jar="$fork/$module/target/$artifact-$version.jar"
    test -s "$jar"
    mvn -B -ntp -N -f "$root/sink-connector/pom.xml" org.apache.maven.plugins:maven-install-plugin:2.4:install-file \
        -Dfile="$jar" -DgroupId=io.debezium -DartifactId="$artifact" \
        -Dversion="$version-local" -Dpackaging=jar -DgeneratePom=true
done
