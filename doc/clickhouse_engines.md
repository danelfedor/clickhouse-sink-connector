# ClickHouse replication

`auto.create.tables.replicated` defaults to `true`. The connector expects a
`Replicated` database to propagate DDL and replicated table engines to copy
the data. Creating the database on a single node does not create a second
replica. Provision the destination and state databases on the intended
replicas before starting the connector.

| Table | Default engine |
| --- | --- |
| Business table with a usable primary key | `ReplicatedReplacingMergeTree` with a version and delete marker |
| Business table without a usable primary key | `ReplicatedMergeTree` with `ORDER BY tuple()` |
| Debezium JDBC offsets and schema history on ClickHouse | `ReplicatedReplacingMergeTree` |
| Kafka topic offsets, when enabled | `ReplicatedAggregatingMergeTree` |

Keyless tables retain duplicate records. A stable source key is required
for current-state updates and deletes. The connector retains explicitly
configured KeeperMap storage and leaves non-ClickHouse storage alone.
Set `auto.create.tables.replicated: false` explicitly for an isolated
standalone server without Keeper.

## Provisioning

The following example assumes a configured one-shard, two-replica cluster
named `cluster`. Check the topology and Keeper access on both nodes first.
The replicas of each shard must share `{shard}` and use distinct `{replica}`
values. The connector's business table DDL also requires storage policy
`policy_1` on each node.

```sql
CREATE DATABASE sales_m ON CLUSTER cluster
ENGINE = Replicated('/clickhouse/databases/sales_m', '{shard}', '{replica}');

CREATE DATABASE altinity_sink_connector ON CLUSTER cluster
ENGINE = Replicated('/clickhouse/databases/altinity_sink_connector', '{shard}', '{replica}');
```

Use one connector writer per source. Point it at one replica. The database
distributes table DDL, so the connector issues that DDL only once. Table
engines use `/clickhouse/tables/{uuid}/{shard}` and `{replica}`.

```yaml
auto.create.tables: true
auto.create.tables.replicated: true
clickhouse.database.override.map: "sales:sales_m"
offset.storage.jdbc.offset.table.name: "altinity_sink_connector.replica_source_info"
schema.history.internal.jdbc.schema.history.table.name: "altinity_sink_connector.replicate_schema_history"
```

Use unique state table names for independent connectors. Existing JDBC
MergeTree templates are converted when replication is enabled. Explicit
replica arguments are preserved. A configuration change does not convert
existing tables. Before upgrading, pause writers and back up the original
tables, including the checkpoint and schema history. Copy into new replicated
tables, verify both replicas, then switch the database names. Keep the
configured state names and topic prefix consistent to resume existing offsets.

## Verification

Run on both replicas. For a two-replica shard, verify that every expected
table appears with two active replicas, zero pending entries and no read-only
or expired sessions.

```sql
SELECT database, table, engine, total_replicas, active_replicas,
       is_readonly, is_session_expired, queue_size
FROM system.replicas
WHERE database IN ('sales_m', 'altinity_sink_connector')
ORDER BY database, table;
```

Use `python3 scripts/verify-sync.py sales:sales_m --require-replicas 2 --full-time`
with credentials from the environment. Repeat with the other node's
`CLICKHOUSE_PORT` to check its local queue too.
