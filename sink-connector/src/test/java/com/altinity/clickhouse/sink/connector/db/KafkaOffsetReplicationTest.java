package com.altinity.clickhouse.sink.connector.db;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class KafkaOffsetReplicationTest {
    private static final String REPLICATED = "ReplicatedAggregatingMergeTree";
    private final List<String> ddl = new ArrayList<>();
    private String databaseEngine = "Replicated";
    private boolean checkingDatabase;
    private int databaseChecks;

    private void initialize(boolean replicated, String existingEngine, String engineAfterCreate) {
        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "execute":
                            ddl.add((String) args[0]);
                            return false;
                        case "setString":
                            assertEquals(checkingDatabase ? "active_db" : "topic_offsets", args[1]);
                            return null;
                        case "executeQuery":
                            String engine = checkingDatabase ? databaseEngine : (ddl.isEmpty() ? existingEngine : engineAfterCreate);
                            return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ResultSet.class},
                                    (rs, call, values) -> switch (call.getName()) {
                                        case "next" -> engine != null;
                                        case "getString" -> engine;
                                        case "close" -> null;
                                        default -> throw new UnsupportedOperationException(call.getName());
                                    });
                        case "close":
                            return null;
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
        Connection connection = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "isClosed" -> false;
                    case "getSchema" -> "active_db";
                    case "createStatement" -> statement;
                    case "prepareStatement" -> {
                        assertTrue(replicated);
                        checkingDatabase = "SELECT engine FROM system.databases WHERE name = ?".equals(args[0]);
                        if (checkingDatabase) {
                            databaseChecks++;
                        } else {
                            assertEquals("SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = ?", args[0]);
                        }
                        yield statement;
                    }
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        var config = new ClickHouseSinkConnectorConfig(Map.of("auto.create.tables.replicated", Boolean.toString(replicated),
                "enable.kafka.offset", "true", "kafka.offset.metadata.table", "topic_offsets"));
        var credentials = new com.altinity.clickhouse.sink.connector.model.DBCredentials();
        credentials.setPort(8123);
        DbKafkaOffsetWriter.prepareIfEnabled(config, credentials, "active_db", connection);
    }

    @Test
    void createsReplicatedOffsetTable() {
        initialize(true, null, REPLICATED);
        assertEquals(1, databaseChecks);
        assertEquals(1, ddl.size());
        assertTrue(ddl.getFirst().contains("ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')"));
        assertTrue(ddl.getFirst().contains("SimpleAggregateFunction(max, UInt64)"));
        assertTrue(ddl.getFirst().endsWith("ORDER BY (_topic, _partition)"));
    }

    @Test
    void retainsStandaloneModeWithoutMetadataLookup() {
        initialize(false, null, null);
        assertEquals(1, ddl.size());
        assertTrue(ddl.getFirst().contains("ENGINE = AggregatingMergeTree ORDER BY (_topic, _partition)"));
    }

    @Test
    void acceptsExistingReplicatedTableWithoutDdl() {
        initialize(true, REPLICATED, null);
        assertEquals(0, databaseChecks);
        assertTrue(ddl.isEmpty());
    }

    @Test
    void refusesToCreateOffsetTableInAtomicDatabase() {
        databaseEngine = "Atomic";
        var failure = assertThrows(IllegalStateException.class, () -> initialize(true, null, REPLICATED));
        assertTrue(failure.getCause().getMessage().contains("active_db"));
        assertTrue(ddl.isEmpty());
    }

    @Test
    void rejectsExistingStandaloneTableWithoutDdl() {
        var failure = assertThrows(IllegalStateException.class, () -> initialize(true, "AggregatingMergeTree", null));
        assertTrue(failure.getMessage().contains("topic_offsets"));
        assertTrue(failure.getMessage().contains("auto.create.tables.replicated=true requires " + REPLICATED));
        assertTrue(ddl.isEmpty());
    }

    @Test
    void verifiesEngineAfterConcurrentCreation() {
        assertThrows(IllegalStateException.class, () -> initialize(true, null, "AggregatingMergeTree"));
        assertEquals(1, ddl.size());
    }
}
