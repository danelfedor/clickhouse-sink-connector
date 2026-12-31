package com.altinity.clickhouse.debezium.embedded.cdc;

import org.junit.jupiter.api.Test;

import java.util.Properties;

import static com.altinity.clickhouse.debezium.embedded.cdc.DebeziumJdbcStorageOperations.configureStorage;
import static com.altinity.clickhouse.sink.connector.db.ClickHouseDbConstants.CLUSTER_STR;
import static org.junit.jupiter.api.Assertions.*;

class ReplicatedJdbcStorageTest {
    private static final String OFFSET = "offset.storage.jdbc.offset.table.";
    private static final String HISTORY = "schema.history.internal.jdbc.schema.history.table.";
    private final Properties props = new Properties();

    ReplicatedJdbcStorageTest() {
        props.setProperty("offset.storage", "io.debezium.storage.jdbc.offset.JdbcOffsetBackingStore");
        props.setProperty("offset.storage.jdbc.url", "jdbc:clickhouse://localhost:8123/meta");
        props.setProperty("schema.history.internal", "io.debezium.storage.jdbc.history.JdbcSchemaHistory");
        props.setProperty("schema.history.internal.jdbc.url", "jdbc:ch://localhost:8123/meta");
    }

    @Test
    void usesReplicatedDefaultsAndStableReadOrder() {
        configureStorage(props, true);
        String offsetDdl = props.getProperty(OFFSET + "ddl");
        String historyDdl = props.getProperty(HISTORY + "ddl");
        assertTrue(offsetDdl.contains("ReplicatedReplacingMergeTree(" + CLUSTER_STR + ", _version) ORDER BY offset_key"));
        assertTrue(offsetDdl.contains("_version UInt64 MATERIALIZED"));
        assertTrue(historyDdl.contains("ReplicatedReplacingMergeTree(" + CLUSTER_STR + ", record_insert_seq) ORDER BY id"));
        assertTrue(props.getProperty(OFFSET + "select").contains("FROM %s FINAL ORDER BY record_insert_ts, record_insert_seq"));
        assertTrue(props.getProperty(HISTORY + "select").endsWith("record_insert_ts, record_insert_seq, id, history_data_seq"));
        assertEquals("SELECT 1", props.getProperty(OFFSET + "delete"));
        Properties configured = (Properties) props.clone();
        configureStorage(props, true);
        assertEquals(configured, props);
    }

    @Test
    void changesOnlyTheStorageEngineInCustomSql() {
        String start = "CREATE TABLE %s (note String DEFAULT 'ENGINE = Memory', v UInt64)\n/* ENGINE=Log */ ENGINE = ";
        String end = " ORDER BY note SETTINGS index_granularity = 1024";
        props.setProperty(OFFSET + "ddl", start + "ReplacingMergeTree(v)" + end);
        props.setProperty(OFFSET + "select", "SELECT * FROM %s FINAL ORDER BY v");
        props.setProperty(OFFSET + "delete", "select 1 where 0");
        props.setProperty(HISTORY + "ddl", "CREATE TABLE %s (id String) ENGINE=MergeTree() ORDER BY id");
        configureStorage(props, true);
        assertEquals(start + "ReplicatedReplacingMergeTree(" + CLUSTER_STR + ", v)" + end, props.getProperty(OFFSET + "ddl"));
        assertEquals("SELECT * FROM %s FINAL ORDER BY v", props.getProperty(OFFSET + "select"));
        assertEquals("select 1 where 0", props.getProperty(OFFSET + "delete"));
        assertEquals("CREATE TABLE %s (id String) ENGINE=ReplicatedMergeTree(" + CLUSTER_STR + ") ORDER BY id",
                props.getProperty(HISTORY + "ddl"));
        assertNull(props.getProperty(HISTORY + "select"));
    }

    @Test
    void leavesKeeperMapAndExplicitReplicaArgumentsUntouched() {
        props.setProperty(OFFSET + "ddl", "CREATE TABLE %s (id String) ENGINE=KeeperMap('/offsets',10) PRIMARY KEY id");
        props.setProperty(OFFSET + "delete", "select 1");
        String history = "CREATE TABLE %s (id String, seq UInt64) ENGINE=ReplicatedReplacingMergeTree('/custom', '{replica}', seq) ORDER BY id";
        props.setProperty(HISTORY + "ddl", history);
        props.setProperty(HISTORY + "select", "SELECT * FROM %s ORDER BY seq");
        Properties original = (Properties) props.clone();
        configureStorage(props, true);
        assertEquals(original, props);
    }

    @Test
    void leavesStandaloneAndOtherBackendsUntouched() {
        Properties original = (Properties) props.clone();
        configureStorage(props, false);
        assertEquals(original, props);
        props.setProperty("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore");
        props.setProperty("schema.history.internal.jdbc.url", "jdbc:postgresql://localhost/meta");
        original = (Properties) props.clone();
        configureStorage(props, true);
        assertEquals(original, props);
    }

    @Test
    void refusesAtomicDatabasesAndExistingLocalTables() {
        for (ReplicatedJdbcStorage store : ReplicatedJdbcStorage.values()) {
            assertThrows(IllegalStateException.class, () -> store.checkEngines(props, "meta", "state", null, null));
            assertThrows(IllegalStateException.class, () -> store.checkEngines(props, "meta", "state", "Atomic", "ReplicatedMergeTree"));
            assertThrows(IllegalStateException.class, () -> store.checkEngines(props, "meta", "state", "Replicated", "ReplacingMergeTree"));
            store.checkEngines(props, "meta", "state", "Replicated", null);
            store.checkEngines(props, "meta", "state", "Replicated", "ReplicatedReplacingMergeTree");
            for (String incompatible : new String[]{"KeeperMap", "ReplicatedMergeTree", "ReplicatedSummingMergeTree"}) {
                var error = assertThrows(IllegalStateException.class, () ->
                        store.checkEngines(props, "meta", "state", "Replicated", incompatible));
                assertTrue(error.getMessage().contains("ReplicatedReplacingMergeTree"));
                assertTrue(error.getMessage().contains(incompatible));
            }
        }
    }

    @Test
    void existingStorageMustMatchCustomEngineAndPreserveRecoveryQueriesOnRestart() {
        props.setProperty(OFFSET + "ddl", "CREATE TABLE %s (id String) ENGINE=KeeperMap('/offsets') PRIMARY KEY id");
        props.setProperty(OFFSET + "select", "SELECT * FROM %s");
        props.setProperty(HISTORY + "ddl", "CREATE TABLE %s (id String) ENGINE=MergeTree ORDER BY id");
        props.setProperty(HISTORY + "select", "SELECT * FROM %s ORDER BY id");
        configureStorage(props, true);
        Properties first = (Properties) props.clone();
        configureStorage(props, true);
        assertEquals(first, props);
        assertEquals("SELECT 1", props.getProperty(OFFSET + "delete"));
        assertEquals("SELECT * FROM %s", props.getProperty(OFFSET + "select"));
        assertEquals("SELECT * FROM %s ORDER BY id", props.getProperty(HISTORY + "select"));
        ReplicatedJdbcStorage.OFFSET.checkEngines(props, "meta", "offsets", "Replicated", "KeeperMap");
        ReplicatedJdbcStorage.HISTORY.checkEngines(props, "meta", "history", "Replicated", "ReplicatedMergeTree");
        assertThrows(IllegalStateException.class, () -> ReplicatedJdbcStorage.OFFSET.checkEngines(
                props, "meta", "offsets", "Replicated", "ReplicatedReplacingMergeTree"));
    }

    @Test
    void handlesBareMergeTreeWithAnEngineColumn() {
        props.setProperty(OFFSET + "ddl", "CREATE TABLE %s (engine String) ENGINE mergetree ORDER BY engine");
        configureStorage(props, true);
        assertEquals("CREATE TABLE %s (engine String) ENGINE ReplicatedMergeTree(" + CLUSTER_STR + ") ORDER BY engine",
                props.getProperty(OFFSET + "ddl"));
    }

    @Test
    void rejectsUnsupportedOrMissingEngines() {
        for (String ddl : new String[]{"CREATE TABLE %s (id String) ENGINE=Memory", "CREATE TABLE %s (id String)"}) {
            props.setProperty(OFFSET + "ddl", ddl);
            var error = assertThrows(IllegalArgumentException.class, () -> configureStorage(props, true));
            assertTrue(error.getMessage().contains(OFFSET + "ddl"));
        }
    }
}
