package com.altinity.clickhouse.sink.connector.db;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.model.DBCredentials;
import org.apache.kafka.common.TopicPartition;

import java.sql.*;
import java.util.HashMap;
import java.util.Map;

import static com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfigVariables.AUTO_CREATE_TABLES_REPLICATED;
import static com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfigVariables.ENABLE_KAFKA_OFFSET;
import static com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfigVariables.KAFKA_OFFSET_METADATA_TABLE;
import static com.altinity.clickhouse.sink.connector.db.ClickHouseDbConstants.*;

public class DbKafkaOffsetWriter extends BaseDbWriter {

    private final String table;
    private final String tableName;
    private final boolean replicated;

    /** Check the offset destination before any business rows are written, especially for keyless tables. */
    public static DbKafkaOffsetWriter prepareIfEnabled(ClickHouseSinkConnectorConfig config, DBCredentials credentials,
                                                        String database, Connection connection) {
        if (!config.getBoolean(ENABLE_KAFKA_OFFSET.toString())) {
            return null;
        }
        return new DbKafkaOffsetWriter(credentials.getHostName(), credentials.getPort(), database,
                config.getString(KAFKA_OFFSET_METADATA_TABLE.toString()), credentials.getUserName(),
                credentials.getPassword(), config, connection);
    }

    public DbKafkaOffsetWriter(
            String hostName,
            Integer port,
            String database,
            String tableName,
            String userName,
            String password,
            ClickHouseSinkConnectorConfig config,
            Connection connection
    ) {

        super(hostName, port, database, userName, password, config, connection);

        this.tableName = tableName;
        this.table = "`" + tableName.replace("`", "``") + "`";
        this.replicated = config.getBoolean(AUTO_CREATE_TABLES_REPLICATED.toString());
        createOffsetTable();
    }

    public void createOffsetTable() {
        Connection connection = getConnection();
        try {
            if (replicated) {
                if (hasReplicatedOffsetTable(connection)) {
                    return;
                }
                DBMetadata.requireReplicatedDatabase(connection, connection.getSchema());
            }
            String ddl = replicated ? REPLICATED_OFFSET_TABLE_CREATE_SQL : OFFSET_TABLE_CREATE_SQL;
            try (Statement statement = connection.createStatement()) {
                statement.execute(ddl.formatted(table));
            }
            // A concurrent creator may have won the CREATE IF NOT EXISTS race.
            if (replicated && !hasReplicatedOffsetTable(connection)) {
                throw new IllegalStateException("Cannot verify replication for Kafka offset table " + table);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to initialize Kafka offset table " + table, e);
        }
    }

    private boolean hasReplicatedOffsetTable(Connection connection) throws SQLException {
        // Reads and writes use unqualified names, so check the same database as the active JDBC connection.
        String sql = "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                String engine = rs.getString(1);
                if (!REPLICATED_OFFSET_ENGINE.equals(engine)) {
                    throw new IllegalStateException("Kafka offset table " + table + " uses " + engine + ". "
                            + AUTO_CREATE_TABLES_REPLICATED + "=true requires " + REPLICATED_OFFSET_ENGINE
                            + ". Migrate the existing table before restarting the connector.");
                }
                return true;
            }
        }
    }

    public void insertTopicOffsetMetadata(Map<TopicPartition, Long> offsets) throws SQLException {
        if (offsets.isEmpty()) {
            return;
        }
        String sql = "INSERT INTO " + table + " (_topic, _partition, _offset) VALUES (?, ?, ?)";
        try (PreparedStatement ps = getConnection().prepareStatement(sql)) {
            for (Map.Entry<TopicPartition, Long> entry : offsets.entrySet()) {
                ps.setString(1, entry.getKey().topic());
                ps.setInt(2, entry.getKey().partition());
                ps.setLong(3, entry.getValue());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    public Map<TopicPartition, Long> getStoredOffsets() throws SQLException {
        Map<TopicPartition, Long> result = new HashMap<>();
        // AggregatingMergeTree may still contain multiple unmerged rows for a partition.
        String sql = "SELECT _topic, _partition, max(_offset) FROM " + table + " GROUP BY _topic, _partition";
        try (Statement stmt = getConnection().createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                result.put(new TopicPartition(rs.getString(1), rs.getInt(2)), rs.getLong(3));
            }
        }
        return result;
    }
}
