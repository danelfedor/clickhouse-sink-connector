"""Check that the shaded application really contains the freshly built connector classes."""
import os
import sys
from pathlib import Path
from xml.etree import ElementTree
from zipfile import ZipFile

fork = Path(os.environ["DEBEZIUM_DIR"])
modules = {
    "debezium-connector-binlog": ["connector/binlog/BinlogSnapshotChangeEventSource"],
    "debezium-storage/debezium-storage-jdbc": [
        "storage/jdbc/RetriableConnection",
        "storage/jdbc/history/JdbcSchemaHistory",
        "storage/jdbc/offset/JdbcOffsetBackingStore",
    ],
}

if len(sys.argv) != 2:
    sys.exit("Expected exactly one lightweight application JAR")
root = Path(__file__).resolve().parents[1]
kafka = [path for path in (root / "sink-connector/target").glob("clickhouse-kafka-sink-connector-*.jar")
         if not path.name.endswith(("-sources.jar", "-javadoc.jar"))]
if len(kafka) != 1:
    sys.exit("Expected exactly one Kafka connector JAR")

with ZipFile(sys.argv[1]) as app:
    for module, classes in modules.items():
        for name in classes:
            entry = f"io/debezium/{name}.class"
            source = (fork / module / "target/classes" / entry).read_bytes()
            if app.read(entry) != source:
                sys.exit(f"Packaged class differs from local Debezium build: {entry}")

driver = "com/clickhouse/jdbc/ClickHouseDriver.class"
for package in [kafka[0], Path(sys.argv[1])]:
    pom = ElementTree.parse(package.parent.parent / "pom.xml")
    release = int(pom.findtext("{*}properties/{*}maven.compiler.release"))
    with ZipFile(package) as app:
        if app.namelist().count(driver) != 1:
            sys.exit(f"Expected a single ClickHouse JDBC driver in {package}")
        for entry in ("com/altinity/clickhouse/sink/connector/db/DBMetadata.class",
                      "io/debezium/storage/jdbc/history/JdbcSchemaHistory.class"):
            bytecode = app.read(entry)
            if int.from_bytes(bytecode[6:8], "big") != release + 44:
                sys.exit(f"Unexpected bytecode version for {entry} in {package}")
print("Verified packaged Debezium classes, Java bytecode and JDBC driver")
