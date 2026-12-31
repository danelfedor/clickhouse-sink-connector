package com.altinity.clickhouse.debezium.embedded.cdc;

import io.debezium.storage.jdbc.offset.JdbcOffsetBackingStoreConfig;
import org.json.simple.JSONObject;
import org.json.simple.JSONArray;
import org.json.simple.parser.JSONParser;
import org.json.simple.parser.ParseException;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

public class DebeziumOffsetStorage {

    // MySQL parameters
    public static final String BINLOG_POS = "binlog_position";
    public static final String BINLOG_FILE = "binlog_file";

    public static final String GTID = "gtid";

    // PostgreSQL parameters
    public static final String LSN_PROCESSED = "lsn_proc";
    public static final String LSN = "lsn";

    // Source Host
    public static final String SOURCE_HOST = "source_host";
    public static final String SOURCE_PORT = "source_port";
    public static final String SOURCE_USER = "source_user";
    public static final String SOURCE_PASSWORD = "source_password";


    public String getOffsetKey(Properties props) {
        String name = props.getProperty("name", "engine");
        String server = props.getProperty("topic.prefix", "embeddedconnector");
        return JSONArray.toJSONString(List.of(name, Map.of("server", server)));
    }

    static String quotedTable(String name) {
        String[] parts = name.split("\\.", -1);
        if (parts.length > 2) {
            throw new IllegalArgumentException("Expected table or database.table");
        }
        for (int i = 0; i < parts.length; i++) {
            if (parts[i].isBlank()) {
                throw new IllegalArgumentException("Empty JDBC storage identifier");
            }
            parts[i] = "`" + parts[i].replace("`", "``") + "`";
        }
        return String.join(".", parts);
    }

    private String readTable(Properties props, Connection connection) throws SQLException {
        String name = ReplicatedJdbcStorage.OFFSET.tableName(props);
        int dot = name.lastIndexOf('.');
        String database = dot < 0 ? connection.getSchema() : name.substring(0, dot);
        // KeeperMap and plain MergeTree cannot use FINAL. Inspect the table that will be read.
        try (PreparedStatement stmt = connection.prepareStatement(
                "SELECT engine FROM system.tables WHERE database = ? AND name = ?")) {
            stmt.setString(1, database);
            stmt.setString(2, name.substring(dot + 1));
            try (ResultSet rs = stmt.executeQuery()) {
                if (!rs.next()) {
                    throw new SQLException("JDBC offset table does not exist: " + name);
                }
                return quotedTable(name) + (rs.getString(1).endsWith("ReplacingMergeTree") ? " FINAL" : "");
            }
        }
    }

    // Filter by the connector namespace and server, retaining additional partition fields for status queries.
    PreparedStatement latestStatus(Properties props, Connection connection) throws SQLException {
        String sql = "SELECT * FROM " + readTable(props, connection)
                + " WHERE JSONExtractString(offset_key, 1) = ? AND JSONExtractString(offset_key, 2, 'server') = ?"
                + " ORDER BY record_insert_ts DESC, record_insert_seq DESC LIMIT 1";
        PreparedStatement stmt = connection.prepareStatement(sql);
        stmt.setString(1, props.getProperty("name", "engine"));
        stmt.setString(2, props.getProperty("topic.prefix", "embeddedconnector"));
        return stmt;
    }

    public void deleteOffsetStorageRow(String offsetKey, Properties props, Connection connection) throws SQLException {
        String table = quotedTable(ReplicatedJdbcStorage.OFFSET.tableName(props));
        try (PreparedStatement statement = connection.prepareStatement("DELETE FROM " + table + " WHERE offset_key = ?")) {
            statement.setString(1, offsetKey);
            statement.executeUpdate();
        }
    }

    public void deleteSchemaHistoryTable(String topicPrefix, String tableName, Connection connection) throws SQLException {
        String sql = "DELETE FROM " + quotedTable(tableName) + " WHERE JSONExtractString(history_data, 'source', 'server') = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, topicPrefix);
            statement.executeUpdate();
        }
    }

    public String getDebeziumStorageStatusQuery(Properties props, Connection connection) throws SQLException {
        String sql = "SELECT offset_val FROM " + readTable(props, connection)
                + " WHERE offset_key = ? ORDER BY record_insert_ts DESC, record_insert_seq DESC LIMIT 1";
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, getOffsetKey(props));
            try (ResultSet rs = stmt.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    public String updateBinLogInformation(String record, String binLogFile, String binLogPosition, String gtids) throws ParseException {
        JSONObject jsonObject = new JSONObject();
        if(record != null && !record.isEmpty()) {
            jsonObject = (JSONObject) new JSONParser().parse(record);
        } else {
            jsonObject.put("ts_sec", System.currentTimeMillis() / 1000);
            jsonObject.put("transaction_id", null);
        }

        if(binLogFile != null && !binLogFile.isEmpty()) {
            jsonObject.put("file", binLogFile);
        }

        if(binLogPosition != null && !binLogPosition.isEmpty()) {
            jsonObject.put("pos", binLogPosition);
        }

        if(gtids != null && !gtids.isEmpty()) {
            jsonObject.put("gtids", gtids);
        }

        return jsonObject.toJSONString();
    }

    public String updateLsnInformation(String record, String lsn) throws ParseException {
        long lsnLong;
        if (lsn != null && lsn.matches("[0-9a-fA-F]{1,8}/[0-9a-fA-F]{1,8}")) {
            String[] parts = lsn.split("/");
            lsnLong = (Long.parseLong(parts[0], 16) << 32) | Long.parseLong(parts[1], 16);
        } else {
            lsnLong = Long.parseLong(lsn);
        }
        JSONObject jsonObject = record == null || record.isBlank()
                ? new JSONObject() : (JSONObject) new JSONParser().parse(record);

        jsonObject.put(LSN_PROCESSED, lsnLong);
        jsonObject.put(LSN, lsnLong);

        return jsonObject.toJSONString();
    }

    public void updateDebeziumStorageRow(Connection connection, String tableName, String offsetKey, String offsetVal,
                                         long currentTs) throws SQLException {

        try(PreparedStatement sql = connection.prepareStatement(String.format(JdbcOffsetBackingStoreConfig.DEFAULT_TABLE_INSERT, quotedTable(tableName)))) {

            sql.setString(1, UUID.randomUUID().toString());
            sql.setString(2, offsetKey);
            sql.setString(3, offsetVal);
            sql.setTimestamp(4, new Timestamp(currentTs));
            sql.setInt(5, 1);
            sql.executeUpdate();
        }
    }

}
