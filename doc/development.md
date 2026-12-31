# Building and checking the sink connector

Use JDK 21 for both Java modules and the local Debezium fork. Set `JAVA_HOME`
and confirm that `mvn -v` reports Java 21. The Kafka Connect worker that loads
the plugin also needs Java 21. Both modules use Debezium 3.0.0.Final and the
ClickHouse JDBC 0.11.3 driver with the `all` classifier.

## Standard build

From the repository root, install the Kafka library before packaging the
lightweight application.

```sh
mvn -B -f sink-connector/pom.xml clean install -DskipTests
mvn -B -f sink-connector-lightweight/pom.xml clean package -DskipTests
```

The runnable JAR is under `sink-connector-lightweight/target/`. This build
uses the standard Maven coordinates. Use the local workflow below to include
custom binlog and JDBC storage changes.

After packaging, `scripts/build-image.sh sink-local:review` builds a local
image with a freshly compiled Go CLI. The two `build_docker.sh` wrappers
also publish to their configured registries. Set `DEBEZIUM_DIR` in the
environment before running a wrapper to include the custom modules.

## Local Debezium and ClickHouse 26.8

`./check.sh --local` builds the sibling `../debezium` checkout with its Maven
wrapper, runs binlog and JDBC storage tests, and installs both modules under
`3.0.0.Final-local`. Set `DEBEZIUM_DIR` to override that location. The check
compares the packaged classes to the compiled fork classes before using the
application JAR to test ClickHouse. It uses the local HTTP port 8123 by
default. Set `CLICKHOUSE_HTTP_PORT` to override it.

Supply passwords through the environment. The example below reads up to 32
distinct numeric IDs from an existing local MySQL table. Omit the MySQL
variables to use synthetic IDs. The MySQL connection is read-only.

```bash
export CLICKHOUSE_USER=default
read -rs -p "ClickHouse password " CLICKHOUSE_PASSWORD && export CLICKHOUSE_PASSWORD
export MYSQL_USER=root MYSQL_PORT=3306
read -rs -p "MySQL password " MYSQL_PASSWORD && export MYSQL_PASSWORD
export MYSQL_DATABASE=test MYSQL_TABLE=products MYSQL_ID_COLUMN=id
./check.sh --local
unset CLICKHOUSE_PASSWORD MYSQL_PASSWORD
```

The check creates one randomly named `sink_check_*` database, writes
synthetic payloads, checks updates and deletes with `FINAL`, and verifies
schema history and offset recovery. It drops that database on exit. The
server must support the project’s `policy_1` storage policy.

To build and verify the custom JAR without a database connection, run
`DEBEZIUM_DIR=../debezium ./check.sh`. For subsequent manual Maven builds,
pass `-Ddebezium.custom.version=3.0.0.Final-local` to **both** module builds.

## Repository checks

Run these commands from the repository root with JDK 21, Maven, Go 1.18 or
newer, Bash 4+, and Python 3. Install the Python dependencies in a virtual
environment with `python3 -m pip install -r sink-connector/python/requirements.txt`.

- `./check.sh` checks shell and Python syntax, runs the comparison tests,
  Go tests and vet, and runs Java tests that need no containers. Maven installs
  the Kafka library locally before testing the lightweight module.
- `./check.sh --docker` also runs the Kafka module's ClickHouse container tests.
- `./check.sh --full` also runs the lightweight Maven integration tests.
  The Python TestFlows suites have separate CI workflows.

## Comparing replicated tables

Use `sink-connector/tests/compare_tables.sh sbtest test` to compare MySQL
database `sbtest` with ClickHouse database `test`. Append source table names to
limit the comparison. Existing `diff_*.sh` scripts supply database and table
defaults. Pause source writes and wait for replication to catch up first.

The scripts read `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_PASSWORD`
and their `CLICKHOUSE_*` equivalents. Defaults match the local test stack
on ports 3306 and 9000. The scripts use `FINAL` on replacing and collapsing
tables, exclude connector metadata, and compare duplicate counts as well
as row contents.
Missing tables, export errors, an empty selection, and differences produce
a nonzero exit status. Temporary exports are removed on exit.

Use the comparison scripts alone for existing databases.
`sink-connector/tests/run_integration_tests.sh` recreates disposable test data.

## Verifying a database mapping

Use the read-only verifier after the initial snapshots finish. For example,
with credentials in the environment, run the following from the repository root.

```sh
python3 scripts/verify-sync.py source:source_m another:another_m \
    --workers 2 --sample-size 32 --full-time --report /tmp/verification.json
```

The verifier compares counts for every MySQL base table, then checks complete
rows at the beginning and end of each primary key range. The report contains
counts and table names only. Use a quiet interval for repeatable counts because
the two servers do not share a transaction. Plain MergeTree tables are read
without `FINAL`.

For new tables without a usable primary key, automatic table creation and
MySQL DDL translation use `MergeTree` or `ReplicatedMergeTree` to keep
duplicate rows. Treat these tables as append-only. Replicating updates and
deletes as a current-state view requires a stable key. Existing tables are
not converted automatically.

`--full-time` also compares every MySQL TIME value, including NULLs, using
the primary key and all TIME fields as a tuple. It keeps a multiset in memory
per worker. Without primary keys it compares the multiset of time tuples.
MySQL `TIME` and `TIME(0)` map to ClickHouse `Time`, while `TIME(p)` with
fractional precision maps to `Time64(p)`. The DDL parser preserves nullability.
Without source DDL, Debezium MicroTime defaults to `Time64(6)` to retain
microseconds. The connector needs no MySQL type changes. After fixing
conversions, replay historical rows that were previously written incorrectly.

## Two-replica checks

Replication now defaults to enabled. Follow [ClickHouse replication](clickhouse_engines.md)
to provision both the target and JDBC state databases before using the
connector. Standalone installations must explicitly set
`auto.create.tables.replicated: false`.

For a two-instance smoke test, set `CLICKHOUSE_REPLICA_HTTP_PORT` to the
second local instance's HTTP port before running `./check.sh --local`.
Both instances must share Keeper and shard settings, have different replica
names, and accept the same test credentials. The test creates a separate
temporary replicated database, writes data and state on the first instance,
reads them on the second, and drops only that test database.
