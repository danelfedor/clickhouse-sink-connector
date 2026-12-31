package com.altinity.clickhouse.debezium.embedded.cdc;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfigVariables;
import com.altinity.clickhouse.sink.connector.db.DBMetadata;
import io.debezium.storage.jdbc.offset.JdbcOffsetBackingStoreConfig;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.simple.JSONArray;
import org.json.simple.JSONObject;
import org.json.simple.parser.ParseException;

import java.sql.*;
import java.util.Map;
import java.util.Properties;

import static com.altinity.clickhouse.debezium.embedded.cdc.ReplicatedJdbcStorage.HISTORY;
import static com.altinity.clickhouse.debezium.embedded.cdc.ReplicatedJdbcStorage.OFFSET;


/**
 * Class that encapsulates all operations on Debezium JDBC Storage (Offset storage and Schema History)
 */
public class DebeziumJdbcStorageOperations {

    private static final Logger log = LogManager.getLogger(DebeziumJdbcStorageOperations.class);

    DebeziumOffsetStorage debeziumOffsetStorage;

    public DebeziumJdbcStorageOperations() {
        this.debeziumOffsetStorage = new DebeziumOffsetStorage();
    }

    /** Prepare ClickHouse JDBC table templates without touching the database. */
    public static void configureStorage(Properties props, boolean replicated) {
        if (replicated) {
            for (ReplicatedJdbcStorage store : ReplicatedJdbcStorage.values()) {
                store.configure(props);
            }
        }
    }

    public static void validateReplicatedStorage(Properties props) throws SQLException {
        for (ReplicatedJdbcStorage store : ReplicatedJdbcStorage.values()) {
            store.validate(props);
        }
    }

    /**
     * Function to create database for Debezium storage.
     * @param props
     */
    void createDatabaseForDebeziumStorage(Connection conn, Properties props) throws SQLException {

        String configuredName = props.getProperty(JdbcOffsetBackingStoreConfig.OFFSET_STORAGE_PREFIX
                + JdbcOffsetBackingStoreConfig.PROP_TABLE_NAME.name());
        if (configuredName == null || !configuredName.contains(".")) {
            return;
        }
        String databaseName = DebeziumOffsetStorage.quotedTable(configuredName.substring(0, configuredName.lastIndexOf('.')));
        String createDbQuery = String.format("create database if not exists %s", databaseName);
        log.info("CREATING DEBEZIUM STORAGE Database: " + createDbQuery);
        new DBMetadata().executeDDLQuery(conn, createDbQuery);
    }

    /**
     * Function to create view for show_replica_status
     * @param config
     * @param props
     */
    void createViewForShowReplicaStatus(Connection conn, ClickHouseSinkConnectorConfig config, Properties props) {
        String view = props.getProperty(ClickHouseSinkConnectorConfigVariables.REPLICA_STATUS_VIEW.toString());
        if(view == null || view.isEmpty() == true) {
            log.warn("Skipping creating view for replica_status as the query was not provided in configuration");
            return;
        }

        try {
            String table = OFFSET.tableName(props);
            String database = table.contains(".") ? table.substring(0, table.lastIndexOf('.')) : conn.getSchema();
            String formattedView = String.format(view, DebeziumOffsetStorage.quotedTable(database),
                    DebeziumOffsetStorage.quotedTable(table));
            new DBMetadata().executeDDLQuery(conn, formattedView);
        } catch (SQLException e) {
            log.error("Error creating the replica status view", e);
        }
    }

    /**
     * Function to delete offsets from Debezium storage.
     * @param props
     */
    public void deleteOffsets(Connection conn, Properties props) throws SQLException {
        String offsetKey = this.debeziumOffsetStorage.getOffsetKey(props);

        this.debeziumOffsetStorage.deleteOffsetStorageRow(offsetKey, props, conn);
    }

    public static Connection openOffsetConnection(Properties props) throws SQLException {
        return OFFSET.connect(props);
    }

    public static Connection openHistoryConnection(Properties props) throws SQLException {
        return HISTORY.connect(props);
    }

    public String getDebeziumStorageStatus(Connection conn, ClickHouseSinkConnectorConfig config, Properties props)
            throws SQLException {
        String table = OFFSET.tableName(props);
        String database = table.contains(".") ? table.substring(0, table.lastIndexOf('.')) : conn.getSchema();
        JSONArray result = new JSONArray();
        var status = ReplicationStatusSingleton.getInstance();
        result.add(Map.of("Seconds_Behind_Source", status.getReplicationLag() / 1000));
        result.add(Map.of("Replica_Running", status.isReplicationRunning()));
        result.add(Map.of("Database", database));
        try (PreparedStatement statement = debeziumOffsetStorage.latestStatus(props, conn);
                ResultSet rows = statement.executeQuery()) {
            if (rows.next()) {
                JSONObject row = new JSONObject();
                var meta = rows.getMetaData();
                for (int i = 1; i <= meta.getColumnCount(); i++) {
                    String column = meta.getColumnName(i);
                    row.put(column, "record_insert_ts".equals(column) ? rows.getString(i) : rows.getObject(i));
                }
                result.add(row);
            }
        }
        return result.toJSONString();
    }

    public long getLatestRecordTimestamp(Connection conn, Properties props) throws SQLException {
        try (PreparedStatement statement = debeziumOffsetStorage.latestStatus(props, conn);
                ResultSet rows = statement.executeQuery()) {
            if (!rows.next()) {
                return -1;
            }
            Timestamp timestamp = rows.getTimestamp("record_insert_ts");
            if (timestamp == null) {
                return -1;
            }
            long time = timestamp.getTime();
            ReplicationStatusSingleton.getInstance().setLastRecordTimestamp(time);
            return time;
        }
    }

    public void updateDebeziumStorageStatus(Connection conn, ClickHouseSinkConnectorConfig config, Properties props,
                                            String binlogFile, String binLogPosition, String gtid) throws SQLException, ParseException {
        String previous = debeziumOffsetStorage.getDebeziumStorageStatusQuery(props, conn);
        String updated = debeziumOffsetStorage.updateBinLogInformation(previous, binlogFile, binLogPosition, gtid);
        writeCheckpoint(conn, props, updated);
    }

    public void deleteSchemaHistory(Connection conn, ClickHouseSinkConnectorConfig config, Properties props) throws SQLException {
        debeziumOffsetStorage.deleteSchemaHistoryTable(props.getProperty("topic.prefix", "embeddedconnector"),
                HISTORY.tableName(props), conn);
    }

    public void updateDebeziumStorageStatus(Connection conn, ClickHouseSinkConnectorConfig config, Properties props,
                                            String lsn) throws SQLException, ParseException {
        String previous = debeziumOffsetStorage.getDebeziumStorageStatusQuery(props, conn);
        writeCheckpoint(conn, props, debeziumOffsetStorage.updateLsnInformation(previous, lsn));
    }

    private void writeCheckpoint(Connection conn, Properties props, String value) throws SQLException {
        // ReplacingMergeTree and KeeperMap replace by offset_key. Never erase the durable checkpoint
        // before the new one has reached ClickHouse.
        debeziumOffsetStorage.updateDebeziumStorageRow(conn, OFFSET.tableName(props),
                debeziumOffsetStorage.getOffsetKey(props), value, System.currentTimeMillis());
    }
}
