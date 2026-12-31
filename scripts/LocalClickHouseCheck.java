import com.altinity.clickhouse.debezium.embedded.cdc.DebeziumChangeEventCapture;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter.CDC_OPERATION;
import com.altinity.clickhouse.sink.connector.db.BaseDbWriter;
import com.altinity.clickhouse.sink.connector.db.DBMetadata;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseDataTypeMapper;
import com.clickhouse.data.ClickHouseDataType;
import io.debezium.time.MicroTime;
import com.altinity.clickhouse.sink.connector.db.HikariDbSource;
import com.altinity.clickhouse.sink.connector.db.DbWriter;
import com.altinity.clickhouse.sink.connector.db.batch.GroupInsertQueryWithBatchRecords;
import com.altinity.clickhouse.sink.connector.db.batch.PreparedStatementExecutor;
import com.altinity.clickhouse.sink.connector.db.operations.ClickHouseAutoCreateTable;
import com.altinity.clickhouse.sink.connector.model.BlockMetaData;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import io.debezium.config.Configuration;
import io.debezium.relational.history.SchemaHistoryMetrics;
import io.debezium.relational.history.TableChanges;
import io.debezium.storage.jdbc.history.JdbcSchemaHistory;
import io.debezium.storage.jdbc.offset.JdbcOffsetBackingStore;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.runtime.standalone.StandaloneConfig;

import java.sql.*;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Opt-in smoke test of the actual shaded jar. Never use a caller-supplied destination database. */
class LocalClickHouseCheck {
    private static final String DB = "sink_check_" + UUID.randomUUID().toString().replace("-", "");
    private static final String URL = "jdbc:clickhouse://127.0.0.1:" + System.getenv().getOrDefault("CLICKHOUSE_HTTP_PORT", "8123") + "/";
    private static final String USER = System.getenv().getOrDefault("CLICKHOUSE_USER", "default");
    private static final String PASSWORD = Objects.requireNonNull(System.getenv("CLICKHOUSE_PASSWORD"));
    private static final Schema ROW = SchemaBuilder.struct().field("id", Schema.INT64_SCHEMA)
            .field("payload", Schema.OPTIONAL_STRING_SCHEMA).build();

    private static void check(boolean valid, String message) {
        if (!valid) throw new IllegalStateException(message);
    }

    private static String identifier(String variable) {
        String value = Objects.requireNonNull(System.getenv(variable), variable);
        check(value.matches("[a-zA-Z0-9_]+"), "Invalid " + variable);
        return "`" + value + "`";
    }

    private static List<Long> sample() throws SQLException {
        if (System.getenv("MYSQL_TABLE") == null) return List.of(1L, 2L);
        String url = "jdbc:mysql://127.0.0.1:" + System.getenv().getOrDefault("MYSQL_PORT", "3306") + "/";
        String key = identifier("MYSQL_ID_COLUMN");
        String table = identifier("MYSQL_DATABASE") + "." + identifier("MYSQL_TABLE");
        List<Long> ids = new ArrayList<>();
        try (Connection mysql = DriverManager.getConnection(url, System.getenv("MYSQL_USER"), System.getenv("MYSQL_PASSWORD"))) {
            mysql.setReadOnly(true);
            try (Statement stmt = mysql.createStatement();
                    ResultSet rows = stmt.executeQuery("SELECT DISTINCT " + key + " FROM " + table
                            + " WHERE " + key + " IS NOT NULL ORDER BY " + key + " LIMIT 32")) {
                while (rows.next()) ids.add(rows.getLong(1));
            }
        }
        check(ids.size() >= 2, "Need at least two distinct numeric IDs");
        return ids;
    }

    private static Struct row(long id, String payload) {
        return new Struct(ROW).put("id", id).put("payload", payload);
    }

    private static ClickHouseStruct event(CDC_OPERATION op, Struct before, Struct after) {
        ClickHouseStruct event = new ClickHouseStruct(1, "source.db.items", null, 0, 1700000000000L, before, after, null, op);
        event.setTs_ms(1700000000000L);
        return event;
    }

    private static void checkWrites(Connection conn, List<Long> ids) throws Exception {
        var config = new ClickHouseSinkConnectorConfig(Map.of("buffer.max.records", "7", "auto.create.tables.replicated", "false"));
        var metadata = new DBMetadata();
        new ClickHouseAutoCreateTable().createNewTable(new ArrayList<>(List.of("id")), "items", DB,
                ROW.fields().toArray(Field[]::new), conn, true, false, "is_deleted");
        var types = metadata.getColumnsDataTypesForTable("items", conn, DB, config);
        var engine = metadata.getTableEngineUsingSystemTables(conn, DB, "items");
        check(types.size() == 4 && engine.left == DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE, "Unexpected metadata " + types);
        var events = new ArrayList<ClickHouseStruct>();
        for (long id : ids) events.add(event(CDC_OPERATION.CREATE, null, row(id, null)));
        events.add(event(CDC_OPERATION.UPDATE, row(ids.getFirst(), null), row(ids.getFirst(), "更新")));
        events.add(event(CDC_OPERATION.DELETE, row(ids.getLast(), null), null));
        DebeziumChangeEventCapture.addVersion(events.subList(0, ids.size()));
        DebeziumChangeEventCapture.addVersion(events.subList(ids.size(), events.size()));
        Map<MutablePair<String, Map<String, Integer>>, List<ClickHouseStruct>> queries = new LinkedHashMap<>();
        check(new GroupInsertQueryWithBatchRecords().groupQueryWithRecords(events, queries, new HashMap<>(),
                config, "items", DB, conn, types), "Cannot group changes");
        check(new PreparedStatementExecutor("is_deleted", null, "_version", DB, ZoneOffset.UTC)
                .addToPreparedStatementBatch("items", queries, new BlockMetaData(), config, conn, "items", types, engine.left),
                "Batch failed");
        try (Statement stmt = conn.createStatement();
                ResultSet rows = stmt.executeQuery("SELECT id, payload, _version FROM items FINAL WHERE is_deleted=0 ORDER BY id")) {
            for (int i = 0; i < ids.size() - 1; i++) {
                check(rows.next() && rows.getLong(1) == ids.get(i), "Missing or unexpected row");
                check(Objects.equals(rows.getString(2), i == 0 ? "更新" : null), "Unexpected payload");
                check((rows.getLong(3) >>> 22) + 1288834974657L == 1700000000000L, "Version timestamp changed");
            }
            check(!rows.next(), "Deleted row survived");
        }
        System.out.println("Verified create/update/delete with " + ids.size() + " sample IDs");
    }

    private static void checkKeylessAndMetadata(Connection conn) throws Exception {
        var config = new ClickHouseSinkConnectorConfig(Map.of("auto.create.tables.replicated", "false"));
        new ClickHouseAutoCreateTable().createNewTable(null, "keyless_rows", DB, ROW.fields().toArray(Field[]::new),
                conn, true, false, null);
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE keylessXrows (unrelated UInt64) ENGINE=Memory");
            var columns = new DBMetadata().getColumnsDataTypesForTable("keyless_rows", conn, DB, config);
            check(columns.keySet().equals(Set.of("id", "payload")), "Wildcard polluted column metadata");
            var strict = new DbWriter("127.0.0.1", 8123, DB, "keyless_rows", USER, PASSWORD,
                    new ClickHouseSinkConnectorConfig(Map.of()), null, conn);
            try {
                strict.wasTableMetaDataRetrieved();
                throw new AssertionError("Replication mode accepted an existing local table");
            } catch (IllegalStateException expected) {
                check(expected.getMessage().contains("Expected a replicated engine"), "Unexpected engine validation error");
            }
            stmt.execute("INSERT INTO keyless_rows VALUES (1,'extra'), (1,'extra')");
            stmt.execute("INSERT INTO keyless_rows VALUES (2,NULL)");
            stmt.execute("OPTIMIZE TABLE keyless_rows FINAL");
            try (ResultSet rows = stmt.executeQuery("SELECT count() FROM keyless_rows")) {
                check(rows.next() && rows.getLong(1) == 3, "Merge lost keyless rows");
            }
            stmt.execute("CREATE TABLE marker_test (id Int64, ver UInt64, is_deleted String) "
                    + "ENGINE=ReplacingMergeTree(ver) ORDER BY id");
            var writer = new DbWriter("127.0.0.1", 8123, DB, "marker_test", USER, PASSWORD, config, null, conn);
            check("ver".equals(writer.getVersionColumn()) && writer.getReplacingMergeTreeDeleteColumn() == null,
                    "Business column treated as a delete marker");
            stmt.execute("DROP TABLE marker_test SYNC");
            stmt.execute("CREATE TABLE marker_test (id Int64, v UInt64, removed UInt8) "
                    + "ENGINE=ReplacingMergeTree(v,removed) ORDER BY id");
            writer.updateColumnNameToDataTypeMap();
            check("v".equals(writer.getVersionColumn()) && "removed".equals(writer.getReplacingMergeTreeDeleteColumn()),
                    "Stale engine metadata");
        }
        System.out.println("Verified keyless duplicates, exact table names and engine metadata refresh");
    }

    private static void checkTimes(Connection conn) throws Exception {
        var config = new ClickHouseSinkConnectorConfig(Map.of("auto.create.tables.replicated", "false"));
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE check_times (a Nullable(Time), b Time64(3), c Time64(6)) ENGINE=Memory");
        }
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO check_times (a,b,c) VALUES (?,?,?)")) {
            long[] values = {61_200_000_000L, 90_062_123_000L, -90_062_123_456L};
            for (int i = 0; i < values.length; i++) {
                ClickHouseDataType target = i == 0 ? ClickHouseDataType.Time : ClickHouseDataType.Time64;
                check(ClickHouseDataTypeMapper.convert(Schema.Type.INT64, MicroTime.SCHEMA_NAME,
                        values[i], i + 1, ps, config, target, ZoneOffset.UTC), "TIME binding failed");
            }
            ps.addBatch();
            ps.executeBatch();
        }
        try (Statement stmt = conn.createStatement();
                ResultSet row = stmt.executeQuery("SELECT toString(a), toString(b), toString(c) FROM check_times")) {
            check(row.next() && "17:00:00".equals(row.getString(1)) && "25:01:02.123".equals(row.getString(2))
                    && "-25:01:02.123456".equals(row.getString(3)), "TIME value or precision changed");
        }
        System.out.println("Verified Time and Time64 with signed and extended durations");
    }

    private static void checkHistory(Connection conn) throws Exception {
        var history = new JdbcSchemaHistory();
        String prefix = "schema.history.internal.jdbc.";
        history.configure(Configuration.create()
                .with(prefix + "url", URL + DB).with(prefix + "user", USER).with(prefix + "password", PASSWORD)
                .with(prefix + "retry.max.attempts", 2)
                .with(prefix + "schema.history.table.name", DB + ".history_log")
                .with(prefix + "schema.history.table.ddl", "CREATE TABLE %s (id String, history_data String, "
                        + "history_data_seq Int32, record_insert_ts DateTime64(3), record_insert_seq Int32) ENGINE=MergeTree ORDER BY id")
                .build(), null, SchemaHistoryMetrics.NOOP, true);
        try {
            history.start();
            history.initializeStorage();
            String ddl = "CREATE TABLE t (id int) /*" + "x".repeat(70000) + "*/";
            history.record(Map.of("server", "test"), Map.of("pos", 1), DB, null, ddl, new TableChanges(), Instant.now());
            check(history.exists(), "Missing schema history");
            try (Statement stmt = conn.createStatement();
                    ResultSet rows = stmt.executeQuery("SELECT count(), max(length(history_data)) FROM history_log")) {
                check(rows.next() && rows.getLong(1) == 1 && rows.getLong(2) > 70000, "Truncated or split schema history");
            }
        } finally {
            history.stop();
        }
        System.out.println("Verified long schema history");
    }

    private static void checkOffsets() throws Exception {
        Map<String, String> settings = new HashMap<>();
        settings.put("key.converter", "org.apache.kafka.connect.json.JsonConverter");
        settings.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        settings.put("offset.storage.file.filename", "unused");
        String prefix = "offset.storage.jdbc.";
        settings.put(prefix + "url", URL + DB);
        settings.put(prefix + "user", USER);
        settings.put(prefix + "password", PASSWORD);
        settings.put(prefix + "retry.max.attempts", "2");
        settings.put(prefix + "offset.table.name", DB + ".replica_offsets");
        settings.put(prefix + "offset.table.ddl", "CREATE TABLE %s (id String, offset_key String, offset_val String, "
                + "record_insert_ts DateTime64(3), record_insert_seq UInt64) ENGINE=ReplacingMergeTree(record_insert_seq) ORDER BY offset_key");
        settings.put(prefix + "offset.table.delete", "SELECT * FROM %s");
        settings.put(prefix + "offset.table.select", "SELECT id, offset_key, offset_val FROM %s FINAL");
        for (int pass = 0; pass < 2; pass++) {
            var store = new JdbcOffsetBackingStore();
            store.configure(new StandaloneConfig(settings));
            try {
                store.start();
                var key = store.toByteBuffer("topic");
                var value = store.toByteBuffer("42");
                if (pass == 0) store.set(Map.of(key, value), (error, result) -> {}).get(20, TimeUnit.SECONDS);
                else check(value.equals(store.get(List.of(key)).get(20, TimeUnit.SECONDS).get(key)), "Offset did not recover");
            } finally {
                store.stop();
            }
        }
        System.out.println("Verified offset recovery after restart");
    }

    public static void main(String[] args) throws Exception {
        List<Long> ids = sample();
        try (Connection admin = DriverManager.getConnection(URL + "default", USER, PASSWORD);
                Statement ddl = admin.createStatement()) {
            String version = admin.getMetaData().getDatabaseProductVersion();
            System.out.println("ClickHouse " + version + ", JDBC " + admin.getMetaData().getDriverVersion());
            check(version.startsWith("26.8."), "Expected local ClickHouse 26.8");
            ddl.execute("CREATE DATABASE " + DB);
            var config = new ClickHouseSinkConnectorConfig(Map.of("clickhouse.jdbc.params", "socket_timeout=30000"));
            try (Connection conn = BaseDbWriter.createConnection(URL + DB, BaseDbWriter.DATABASE_CLIENT_NAME, USER, PASSWORD, DB, config)) {
                check(conn != null, "Failed to create the connector's pooled JDBC connection");
                checkWrites(conn, ids);
                checkKeylessAndMetadata(conn);
                checkTimes(conn);
                checkHistory(conn);
                checkOffsets();
            } finally {
                HikariDbSource.close();
                ddl.execute("DROP DATABASE " + DB + " SYNC");
            }
        }
    }
}
