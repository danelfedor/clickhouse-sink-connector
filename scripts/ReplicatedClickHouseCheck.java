import com.altinity.clickhouse.debezium.embedded.ClickHouseDebeziumEmbeddedApplication;
import com.altinity.clickhouse.debezium.embedded.cdc.DebeziumJdbcStorageOperations;
import com.altinity.clickhouse.debezium.embedded.cdc.DebeziumOffsetStorage;
import org.json.simple.JSONArray;
import org.json.simple.JSONObject;
import org.json.simple.parser.JSONParser;
import com.altinity.clickhouse.debezium.embedded.ddl.parser.MySQLDDLParserService;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.db.BaseDbWriter;
import com.altinity.clickhouse.sink.connector.db.HikariDbSource;
import com.altinity.clickhouse.sink.connector.db.DbKafkaOffsetWriter;
import com.altinity.clickhouse.sink.connector.db.DbWriter;
import com.altinity.clickhouse.sink.connector.db.operations.ClickHouseAutoCreateTable;
import io.debezium.config.Configuration;
import io.debezium.relational.history.SchemaHistoryMetrics;
import io.debezium.relational.history.TableChanges;
import io.debezium.storage.jdbc.history.JdbcSchemaHistory;
import io.debezium.storage.jdbc.offset.JdbcOffsetBackingStore;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.runtime.standalone.StandaloneConfig;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Optional two-instance smoke test. All writes are confined to a new, uniquely named database. */
class ReplicatedClickHouseCheck {
    private static final UUID ID = UUID.randomUUID();
    private static final String DB = "sink_replicas_" + ID.toString().replace("-", "");
    private static final String USER = System.getenv().getOrDefault("CLICKHOUSE_USER", "default");
    private static final String PASSWORD = Objects.requireNonNull(System.getenv("CLICKHOUSE_PASSWORD"));
    private static final int FIRST = Integer.parseInt(System.getenv().getOrDefault("CLICKHOUSE_HTTP_PORT", "8123"));
    private static final int SECOND = Integer.parseInt(System.getenv("CLICKHOUSE_REPLICA_HTTP_PORT"));
    private static final ClickHouseSinkConnectorConfig CONFIG = new ClickHouseSinkConnectorConfig(Map.of());

    private static String url(int port, String name) {
        return "jdbc:clickhouse://127.0.0.1:" + port + "/" + name;
    }

    private static Connection connect(int port, String name) throws Exception {
        return DriverManager.getConnection(url(port, name), USER, PASSWORD);
    }

    private static void expect(Statement stmt, String query, long expected) throws Exception {
        try (var rows = stmt.executeQuery(query)) {
            if (!rows.next() || rows.getLong(1) != expected) {
                throw new AssertionError("Expected " + expected + " for " + query);
            }
        }
    }

    private static void dataTables(Connection conn) throws Exception {
        var auto = new ClickHouseAutoCreateTable();
        Field[] fields = {new Field("id", 0, Schema.INT64_SCHEMA)};
        auto.createNewTable(new ArrayList<>(List.of("id")), "keyed", DB, fields, conn, true, true, "is_deleted");
        auto.createNewTable(null, "keyless", DB, fields, conn, true, true, "is_deleted");
        for (String table : List.of("keyed", "keyless")) {
            var writer = new DbWriter("127.0.0.1", FIRST, DB, table, USER, PASSWORD, CONFIG, null, conn);
            if (!writer.wasTableMetaDataRetrieved() || !writer.getEngine().isReplicated()) {
                throw new AssertionError("Table is not replicated: " + table);
            }
        }
        var parser = new MySQLDDLParserService(CONFIG, DB);
        try (Statement stmt = conn.createStatement()) {
            var ddl = new StringBuffer();
            parser.parseSql("CREATE TABLE business (id INT NOT NULL PRIMARY KEY, closing_time TIME)", "business", ddl);
            stmt.execute(ddl.toString());
            stmt.execute("INSERT INTO business (id, closing_time, _version) VALUES (1, '17:00:00', 1)");
            stmt.execute("INSERT INTO keyed VALUES (1,1,0),(1,2,0),(2,3,1)");
            stmt.execute("INSERT INTO keyless VALUES (3),(3)");
        }
        var kafka = new DbKafkaOffsetWriter("127.0.0.1", FIRST, DB, "kafka_offsets", USER, PASSWORD, CONFIG, conn);
        kafka.insertTopicOffsetMetadata(Map.of(new TopicPartition("replica_check", 0), 71L));
    }

    private static Properties stateSettings(int port) throws Exception {
        var props = new Properties();
        try (var defaults = ReplicatedClickHouseCheck.class.getResourceAsStream("/config.properties")) {
            props.load(Objects.requireNonNull(defaults));
        }
        for (String prefix : List.of("offset.storage.jdbc.", "schema.history.internal.jdbc.")) {
            props.setProperty(prefix + "url", url(port, DB));
            props.setProperty(prefix + "user", USER);
            props.setProperty(prefix + "password", PASSWORD);
        }
        props.setProperty("name", "custom-check");
        props.setProperty("topic.prefix", "replica-source");
        props.setProperty("offset.storage.jdbc.offset.table.name", DB + ".offsets_log");
        props.setProperty("schema.history.internal.jdbc.schema.history.table.name", DB + ".history_log");
        DebeziumJdbcStorageOperations.configureStorage(props, true);
        DebeziumJdbcStorageOperations.validateReplicatedStorage(props);
        return props;
    }

    private static void stateTables(int port, boolean write) throws Exception {
        var props = stateSettings(port);
        var history = new JdbcSchemaHistory();
        history.configure(Configuration.from(props), null, SchemaHistoryMetrics.NOOP, true);
        try {
            history.start();
            if (write) {
                history.record(Map.of("server", props.getProperty("topic.prefix")), Map.of("pos", 1), DB, null,
                        "CREATE TABLE t (id int)", new TableChanges(), Instant.now());
            }
            if (!history.exists()) throw new AssertionError("Schema history missing");
        } finally {
            history.stop();
        }

        var options = new HashMap<String, String>();
        for (String key : props.stringPropertyNames()) options.put(key, props.getProperty(key));
        options.put("key.converter", "org.apache.kafka.connect.json.JsonConverter");
        options.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        options.put("offset.storage.file.filename", "unused");
        var store = new JdbcOffsetBackingStore();
        store.configure(new StandaloneConfig(options));
        try {
            store.start();
            var key = store.toByteBuffer(new DebeziumOffsetStorage().getOffsetKey(props));
            var value = store.toByteBuffer("{\"pos\":42}");
            if (write) {
                store.set(Map.of(key, store.toByteBuffer("{\"pos\":1}")), null).get(15, TimeUnit.SECONDS);
                var other = store.toByteBuffer("[\"custom-check\",{\"server\":\"other-source\"}]");
                store.set(Map.of(key, value, other, store.toByteBuffer("{\"pos\":70}")), null).get(15, TimeUnit.SECONDS);
            } else if (!value.equals(store.get(List.of(key)).get(15, TimeUnit.SECONDS).get(key))) {
                throw new AssertionError("Offset not recovered from second replica");
            }
        } finally {
            store.stop();
        }
    }

    private static void syncTables(Statement a, Statement b) throws Exception {
        for (var node : List.of(a, b)) {
            node.execute("SYSTEM SYNC DATABASE REPLICA " + DB);
            for (var table : List.of("keyed", "keyless", "business", "kafka_offsets", "offsets_log", "history_log")) {
                node.execute("SYSTEM SYNC REPLICA " + DB + "." + table);
            }
        }
    }

    private static void checkManagement(Connection admin, Statement a, Statement b) throws Exception {
        var operations = new DebeziumJdbcStorageOperations();
        var storage = new DebeziumOffsetStorage();
        var props = stateSettings(FIRST);
        // Use a different current database to ensure management queries retain their qualifier.
        String previous = storage.getDebeziumStorageStatusQuery(props, admin);
        if (!"{\"pos\":42}".equals(previous)) throw new AssertionError("Wrong checkpoint before update");
        Connection failing = (Connection) java.lang.reflect.Proxy.newProxyInstance(
                ReplicatedClickHouseCheck.class.getClassLoader(), new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                    if (method.getName().equals("prepareStatement")
                            && args[0].toString().toUpperCase(Locale.ROOT).startsWith("INSERT")) {
                        throw new java.sql.SQLException("Expected insert failure");
                    }
                    return method.invoke(admin, args);
                });
        try {
            operations.updateDebeziumStorageStatus(failing, CONFIG, props, "bin.0002", "45", null);
            throw new AssertionError("Offset update unexpectedly succeeded");
        } catch (java.sql.SQLException expected) {
            if (!"Expected insert failure".equals(expected.getMessage())) throw expected;
        }
        if (!previous.equals(storage.getDebeziumStorageStatusQuery(props, admin))) {
            throw new AssertionError("Failed update lost the previous checkpoint");
        }
        operations.updateDebeziumStorageStatus(admin, CONFIG, props, "bin.0002", "45", null);
        syncTables(a, b);
        var second = stateSettings(SECOND);
        try (Connection replica = DebeziumJdbcStorageOperations.openOffsetConnection(second)) {
            var parser = new JSONParser();
            var result = (JSONArray) parser.parse(operations.getDebeziumStorageStatus(replica, CONFIG, second));
            var entry = (JSONObject) result.get(3);
            var value = (JSONObject) parser.parse((String) entry.get("offset_val"));
            if (!"bin.0002".equals(value.get("file")) || !"45".equals(value.get("pos").toString())
                    || operations.getLatestRecordTimestamp(replica, second) <= 0) {
                throw new AssertionError("Second replica did not return the latest scoped checkpoint");
            }
        }
        operations.deleteOffsets(admin, props);
        operations.deleteSchemaHistory(admin, CONFIG, props);
        syncTables(a, b);
        expect(b, "SELECT count() FROM " + DB + ".offsets_log FINAL", 1);
        expect(b, "SELECT count() FROM " + DB + ".history_log FINAL", 0);
        if (storage.getDebeziumStorageStatusQuery(props, admin) != null) {
            throw new AssertionError("Delete did not target the selected connector");
        }
        System.out.println("Verified per-connector offset updates, failure recovery and scoped deletion");
    }

    private static void checkPoolReload() throws Exception {
        var settings = new Properties();
        settings.setProperty("metrics.enable", "false");
        settings.setProperty("skip_replica_start", "true");
        var config = new ClickHouseSinkConnectorConfig(Map.of("connection.pool.max.size", "1"));
        for (int port : List.of(FIRST, SECOND)) {
            ClickHouseDebeziumEmbeddedApplication.start(null, settings, false);
            try (var conn = BaseDbWriter.createConnection(url(port, DB), BaseDbWriter.DATABASE_CLIENT_NAME,
                    USER, PASSWORD, DB, config)) {
                if (conn == null || HikariDbSource.getInstance(DB) == null) {
                    throw new AssertionError("Failed to open a pool for the test database");
                }
                try (var statement = conn.createStatement()) {
                    expect(statement, "SELECT count() FROM keyless", 2);
                }
            } finally {
                ClickHouseDebeziumEmbeddedApplication.stop();
            }
            if (HikariDbSource.getInstance(DB) != null) {
                throw new AssertionError("Old connection pool survived stop");
            }
        }
        System.out.println("Verified pool cleanup when switching local replicas");
    }

    public static void main(String[] args) throws Exception {
        if (FIRST == SECOND) throw new IllegalArgumentException("Two distinct local HTTP ports required");
        String create = "CREATE DATABASE " + DB + " UUID '" + ID
                + "' ENGINE=Replicated('/clickhouse/databases/" + DB + "', '{shard}', '{replica}')";
        String drop = "DROP DATABASE " + DB + " SYNC";
        try (Connection first = connect(FIRST, "default"); Connection second = connect(SECOND, "default");
                Statement a = first.createStatement(); Statement b = second.createStatement()) {
            a.execute(create);
            try {
                b.execute(create);
                try (Connection writer = connect(FIRST, DB); Connection reader = connect(SECOND, DB);
                        Statement stmt = reader.createStatement()) {
                    dataTables(writer);
                    stateTables(FIRST, true);
                    syncTables(a, b);
                    expect(stmt, "SELECT count() FROM keyed FINAL WHERE id=1 AND _version=2 AND is_deleted=0", 1);
                    expect(stmt, "SELECT count() FROM keyless WHERE id=3", 2);
                    expect(stmt, "SELECT count() FROM business FINAL WHERE toString(closing_time)='17:00:00'", 1);
                    expect(stmt, "SELECT max(_offset) FROM kafka_offsets", 71);
                    stateTables(SECOND, false);
                    checkManagement(first, a, b);
                    checkPoolReload();
                    for (var node : List.of(a, b)) {
                        expect(node, "SELECT count() FROM system.replicas WHERE database='" + DB +
                                "' AND total_replicas=2 AND active_replicas=2 AND NOT is_readonly AND NOT is_session_expired" +
                                " AND queue_size=0 AND (log_max_index=0 OR log_pointer>log_max_index)", 6);
                    }
                    System.out.println("Verified two active replicas for all six data and state tables");
                } finally {
                    b.execute(drop);
                }
            } finally {
                a.execute(drop);
            }
        }
    }
}
