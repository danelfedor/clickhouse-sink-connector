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

    private void initialize(boolean replicated, String existingEngine, String engineAfterCreate) {
        PreparedStatement statement = (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "execute":
                            ddl.add((String) args[0]);
                            return false;
                        case "setString":
                            assertEquals("topic_offsets", args[1]);
                            return null;
                        case "executeQuery":
                            String engine = ddl.isEmpty() ? existingEngine : engineAfterCreate;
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
                    case "createStatement" -> statement;
                    case "prepareStatement" -> {
                        assertTrue(replicated);
                        assertEquals("SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = ?", args[0]);
                        yield statement;
                    }
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        var config = new ClickHouseSinkConnectorConfig(Map.of("auto.create.tables.replicated", Boolean.toString(replicated)));
        new DbKafkaOffsetWriter("localhost", 8123, "default", "topic_offsets", "", "", config, connection);
    }

    @Test
    void createsReplicatedOffsetTable() {
        initialize(true, null, REPLICATED);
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
