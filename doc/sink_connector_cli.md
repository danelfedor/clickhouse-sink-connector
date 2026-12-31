# Sink Connector Lightweight CLI

![CLI architecture](img/sink_connector_cli.drawio.png)

Build the [CLI](../sink-connector-client/) with `go build` in `sink-connector-client/`.
It connects to `localhost:7000` by default. Place `--host`, `--port`, or
`--secure` before the command to override the endpoint.

## Starting and stopping replication

Set `skip_replica_start: "true"` in the connector YAML to start the API with
replication paused. Use `stop_replica` to pause an active connector. The
monitor respects both settings.

Use `start_replica` to start a paused connector or `restart` to reload the
configuration file and restart. With replication enabled, the connector checks
the configured JDBC storage databases and table engines before accepting
startup. If validation fails, correct the configuration and retry. Debezium
starts asynchronously. Run `show_replica_status` and check `Replica_Running`
and the latest checkpoint before resuming dependent jobs.

## Managing checkpoints

For MySQL, stop the connector before changing its position. Replace the
example coordinates with a verified checkpoint for your source.

```sh
./sink-connector-client stop_replica
./sink-connector-client change_replication_source --binlog_file mysql-bin.000042 --binlog_position 1234
./sink-connector-client start_replica
./sink-connector-client show_replica_status
```

For PostgreSQL, `lsn --lsn 1/0000000A` stops replication, updates the LSN,
then requests a start. A failed update leaves replication stopped.

The API uses the configured offset and schema history JDBC endpoints.
Offset operations use `name` and `topic.prefix`. Schema history uses
`topic.prefix` alone, so assign a distinct prefix to each source that
shares a history table. Stop replication and back up the relevant records
before using `delete_offsets` or `delete_schema_history`.

When restarting a source split across several tasks, keep each task's table
filter, connector name, topic prefix, offset table and schema history together.
A table omitted from that task's original snapshot can be absent from its
schema history. Stop the old task before starting its replacement on another
replica.
