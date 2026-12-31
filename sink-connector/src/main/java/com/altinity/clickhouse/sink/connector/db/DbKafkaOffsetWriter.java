package com.altinity.clickhouse.sink.connector.db;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import org.apache.kafka.common.TopicPartition;

import java.sql.*;
import java.util.HashMap;
import java.util.Map;

public class DbKafkaOffsetWriter extends BaseDbWriter {

    private final String table;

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

        this.table = "`" + tableName.replace("`", "``") + "`";
        createOffsetTable();
    }

    public void createOffsetTable() {
        try (Statement statement = getConnection().createStatement()) {
            statement.execute(String.format(ClickHouseDbConstants.OFFSET_TABLE_CREATE_SQL, table));
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to create Kafka offset table", e);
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
