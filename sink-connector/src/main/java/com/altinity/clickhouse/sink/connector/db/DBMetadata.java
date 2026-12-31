package com.altinity.clickhouse.sink.connector.db;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.*;
import java.util.*;

import static com.altinity.clickhouse.sink.connector.db.BaseDbWriter.SYSTEM_DB;


public class DBMetadata {

    private static final Logger log = LogManager.getLogger(DBMetadata.class);

    static int MAX_RETRIES = 2;

    public static void setMaxRetries(int maxRetries) {
        // A zero retry budget still permits the initial query.
        MAX_RETRIES = Math.max(1, maxRetries);
    }

    public enum TABLE_ENGINE {
        COLLAPSING_MERGE_TREE("CollapsingMergeTree"),
        REPLACING_MERGE_TREE("ReplacingMergeTree"),

        REPLICATED_REPLACING_MERGE_TREE("ReplicatedReplacingMergeTree"),

        REPLICATED_MERGE_TREE("ReplicatedMergeTree"),
        REPLICATED_COLLAPSING_MERGE_TREE("ReplicatedCollapsingMergeTree"),
        MERGE_TREE("MergeTree"),

        DEFAULT("default");

        private final String engine;

        public String getEngine() {
            return engine;
        }

        public boolean isReplicated() {
            return engine.startsWith("Replicated");
        }

        public boolean isCollapsing() {
            return this == COLLAPSING_MERGE_TREE || this == REPLICATED_COLLAPSING_MERGE_TREE;
        }

        TABLE_ENGINE(String engine) {
            this.engine = engine;
        }
    }

    public static final String COLLAPSING_MERGE_TREE_SIGN_PREFIX = "CollapsingMergeTree(";
    public static final String REPLACING_MERGE_TREE_VER_PREFIX = "ReplacingMergeTree(";

    public static final String REPLACING_MERGE_TREE_VERSION_WITH_IS_DELETED = "23.2";
    public static final String REPLICATED_REPLACING_MERGE_TREE_VER_PREFIX = "ReplicatedReplacingMergeTree(";
    /**
     * Function to get table engine using system tables.
     * @param conn ClickHouse Connection
     * @param tableName Table Name.
     * @return TABLE_ENGINE type
     */
    public MutablePair<TABLE_ENGINE, String> getTableEngineUsingSystemTables(final Connection conn, final String database,
                                                        final String tableName) {
        try {
            Connection active = HikariDbSource.initiateNewConnectionIfClosed(conn, database);
            String sql = "SELECT engine_full FROM system.tables WHERE database = ? AND name = ?";
            try (PreparedStatement stmt = active.prepareStatement(sql)) {
                stmt.setString(1, database);
                stmt.setString(2, tableName);
                try (ResultSet rs = stmt.executeQuery()) {
                    if (rs.next()) {
                        return getEngineFromResponse(rs.getString(1));
                    }
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read engine for " + database + "." + tableName, e);
        }
        return new MutablePair<>();
    }

    public static void requireReplicatedDatabase(Connection connection, String database) throws SQLException {
        try (PreparedStatement stmt = connection.prepareStatement("SELECT engine FROM system.databases WHERE name = ?")) {
            stmt.setString(1, database);
            try (ResultSet rows = stmt.executeQuery()) {
                if (!rows.next() || !"Replicated".equals(rows.getString(1))) {
                    throw new SQLException("Pre-create a Replicated ClickHouse database for " + database
                            + " before creating replicated tables");
                }
            }
        }
    }

    public MutablePair<TABLE_ENGINE, String> getEngineFromResponse(String response) {
        MutablePair<TABLE_ENGINE, String> result = new MutablePair<>();

        String engine = response.trim();
        boolean replicated = engine.startsWith(TABLE_ENGINE.REPLICATED_REPLACING_MERGE_TREE.engine);
        if (replicated || engine.startsWith(TABLE_ENGINE.REPLACING_MERGE_TREE.engine)) {
            result.left = replicated ? TABLE_ENGINE.REPLICATED_REPLACING_MERGE_TREE : TABLE_ENGINE.REPLACING_MERGE_TREE;
            // Some servers return only the engine name. Preserve the connector default in that case.
            result.right = "_version";
            String prefix = replicated ? REPLICATED_REPLACING_MERGE_TREE_VER_PREFIX : REPLACING_MERGE_TREE_VER_PREFIX;
            if (engine.startsWith(prefix)) {
                String arguments = engine.substring(prefix.length()).trim();
                if (replicated && arguments.startsWith("'")) {
                    // Skip the quoted path and replica name, which may themselves contain commas.
                    arguments = arguments.replaceFirst("^'[^']*'\\s*,\\s*'[^']*'\\s*,?\\s*", "");
                }
                int end = arguments.indexOf(')');
                if (end > 0) {
                    String columns = arguments.substring(0, end).replace("`", "").trim();
                    result.right = replicated ? columns.replaceAll("\\s*,\\s*", ",") : columns;
                }
            }
        } else if (engine.startsWith(COLLAPSING_MERGE_TREE_SIGN_PREFIX)
                || engine.startsWith(TABLE_ENGINE.REPLICATED_COLLAPSING_MERGE_TREE.engine + "(")) {
            result.left = engine.startsWith("Replicated") ? TABLE_ENGINE.REPLICATED_COLLAPSING_MERGE_TREE
                    : TABLE_ENGINE.COLLAPSING_MERGE_TREE;
            String arguments = engine.substring(engine.indexOf('(') + 1, engine.indexOf(')'));
            result.right = arguments.substring(arguments.lastIndexOf(',') + 1).replace("`", "").trim();
        } else if (engine.startsWith(TABLE_ENGINE.REPLICATED_MERGE_TREE.engine)) {
            result.left = TABLE_ENGINE.REPLICATED_MERGE_TREE;
        } else if (engine.contains(TABLE_ENGINE.MERGE_TREE.engine)) {
            result.left = TABLE_ENGINE.MERGE_TREE;
        } else {
            result.left = TABLE_ENGINE.DEFAULT;
        }

        return result;
    }

    /**
     * Function to get the column name and isNullable as key/value pair.
     */
    public Map<String, Boolean> getColumnsIsNullableForTable(String tableName,
                                                             Connection conn,
                                                             String database) throws SQLException {
        Map<String, Boolean> columnsIsNullable = new HashMap<>();

        // Execute the following query to get the column name and isNullable as key/value pair.
        String query = String.format("SELECT name AS column_name, type LIKE 'Nullable(%%' AS is_nullable FROM system.columns WHERE (table = '%s') AND (database = '%s')", tableName, database);
        try{
            MutablePair<ResultSet, PreparedStatement> result = executeQueryWithResultSet(query, conn, database);
            ResultSet rs = result.getLeft();
            PreparedStatement stmt = result.getRight();
            while (rs.next()) {
                String columnName = rs.getString("column_name");
                boolean isNullable = rs.getBoolean("is_nullable");
                columnsIsNullable.put(columnName, isNullable);
            }
            rs.close();
            stmt.close();
        } catch (Exception e) {
            log.error("Error getting columns is nullable", e);
        }
        return columnsIsNullable;
    }
  
    /**
     * Function that uses the DatabaseMetaData JDBC functionality
     * to get the column name and column data type as key/value pair.
     */
    public Map<String, String> getColumnsDataTypesForTable(String tableName,
                                                           Connection conn,
                                                           String database,
                                                           ClickHouseSinkConnectorConfig config) {

        return readColumns(conn, tableName, database, true);
    }

    private Map<String, String> readColumns(Connection conn, String tableName, String database, boolean writableOnly) {
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                conn = HikariDbSource.initiateNewConnectionIfClosed(conn, database);
                Set<String> generated = writableOnly
                        ? getAliasAndMaterializedColumnsForTableAndDatabase(tableName, database, conn)
                        : Collections.emptySet();
                Map<String, String> columns = new LinkedHashMap<>();
                // ClickHouse uses the JDBC schema for the database. Both arguments are patterns,
                // so check the returned names as well (e.g. "sales_1" also matches "salesX1").
                try (ResultSet rs = conn.getMetaData().getColumns(null, database, tableName, null)) {
                    while (rs.next()) {
                        if (!tableName.equals(rs.getString("TABLE_NAME"))
                                || (database != null && !database.equals(rs.getString("TABLE_SCHEM")))) {
                            continue;
                        }
                        String column = rs.getString("COLUMN_NAME");
                        if (writableOnly && (generated.contains(column) || "YES".equalsIgnoreCase(rs.getString("IS_GENERATEDCOLUMN")))) {
                            continue;
                        }
                        columns.put(column, rs.getString("TYPE_NAME"));
                    }
                }
                return columns;
            } catch (SQLException failure) {
                log.error("Cannot read column metadata for {}.{} (attempt {})", database, tableName, attempt, failure);
            }
        }
        return new LinkedHashMap<>();
    }

    /**
     * Function to get the column names which are
     * @return
     */
    public Set<String> getAliasAndMaterializedColumnsForTableAndDatabase(String tableName, String databaseName,
                                                                         Connection conn) throws SQLException {

        String query = "SELECT name FROM system.columns WHERE table = ? AND database = ? " +
                "AND default_kind IN ('ALIAS', 'MATERIALIZED')";
        Set<String> columns = new HashSet<>();
        conn = HikariDbSource.initiateNewConnectionIfClosed(conn, databaseName);
        try (PreparedStatement statement = conn.prepareStatement(query)) {
            statement.setString(1, tableName);
            statement.setString(2, databaseName);
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    columns.add(rs.getString(1));
                }
            }
        }
        return columns;
    }

    /**
     * Function to execute query.
     * @param sql
     * @return
     * @throws SQLException
     */
    public MutablePair<ResultSet, PreparedStatement> executeQueryWithResultSet(String sql, Connection conn, String database) throws Exception {
        for (int attempt = 1; ; attempt++) {
            PreparedStatement ps = null;
            try {
                conn = HikariDbSource.initiateNewConnectionIfClosed(conn, database);
                ps = conn.prepareStatement(sql);
                return new MutablePair<>(ps.executeQuery(), ps);
            } catch (SQLException failure) {
                if (ps != null) {
                    try {
                        ps.close();
                    } catch (SQLException closeFailure) {
                        failure.addSuppressed(closeFailure);
                    }
                }
                if (attempt >= MAX_RETRIES) {
                    throw failure;
                }
                log.warn("Retrying metadata query after attempt {}", attempt, failure);
                try {
                    Thread.sleep(1000L * attempt);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw interrupted;
                }
            }
        }
    }

    private boolean shouldIgnoreDDLError(String errorMessage) {
        // column with this name already exists.
        if (errorMessage.contains("cannot find column") ) {
            return true;
        }
        // cannot find column `innerinsttype` to drop.
        if (errorMessage.contains("cannot add column") && errorMessage.contains("to drop")) {
            return true;
        }
        return false;
    }
    /**
     * Function to execute DDL query
     * @parm sql
     * @return
     * @throws SQLException
     **/
    public void executeDDLQuery(Connection conn, String sql) throws SQLException {
        int retryCount = 0;
        String trimmedSql = sql.trim().toLowerCase();
        // 过滤非DDL语句
        if (!(trimmedSql.startsWith("create") || trimmedSql.startsWith("alter") ||
                trimmedSql.startsWith("drop") || trimmedSql.startsWith("truncate") ||
                trimmedSql.startsWith("rename"))) {
            log.error("Not execute sql" + trimmedSql + "Do not use this func to execute");
            return;
        }
        while (retryCount < MAX_RETRIES) {
            try {
                conn = HikariDbSource.initiateNewConnectionIfClosed(conn, SYSTEM_DB);
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute(sql);
                }
                return;
            } catch(SQLException sqle) {
                String errorMessage = String.valueOf(sqle.getMessage()).toLowerCase(Locale.ROOT);
                if (shouldIgnoreDDLError(errorMessage)) {
                    log.info("Ignoring DDL error: " + errorMessage);
                    break;
                }
                log.error("Error executing query: Retrying: #" + retryCount + ", SQL: " + sql, sqle);
                if (++retryCount >= MAX_RETRIES) {
                    throw sqle;
                }
            }
        }
    }


    /**
     * Function to execute query.
     * @param sql
     * @return
     * @throws SQLException
     */
    public String executeSystemQuery(Connection conn, String sql) throws SQLException {
        String result = null;
        try {
            MutablePair<ResultSet, PreparedStatement> res = executeQueryWithResultSet(sql, conn, SYSTEM_DB);
            ResultSet rs = res.getLeft();
            PreparedStatement stmt = res.getRight();
            if (rs != null && rs.next()) {
                result = rs.getString(1);
            }
            rs.close();
            stmt.close();
        } catch(Exception e) {
            log.error("Unexpected error executing System query: " + sql, e);
        }
        return result;
    }

    public Map<String, String> getColumnsDataTypesForTable(Connection conn, String tableName, String database) {
        return readColumns(conn, tableName, database, false);
    }

    public void truncateTable(Connection conn, String databaseName, String tableName) throws SQLException {
        for (int attempt = 1; ; attempt++) {
            try {
                conn = HikariDbSource.initiateNewConnectionIfClosed(conn, databaseName);
                try (PreparedStatement ps = conn.prepareStatement("TRUNCATE TABLE " + databaseName + "." + tableName)) {
                    ps.execute();
                }
                return;
            } catch (SQLException e) {
                if (attempt >= MAX_RETRIES) {
                    throw e;
                }
                log.warn("Retrying truncate of {}.{}", databaseName, tableName, e);
            }
        }
    }

    public PreparedStatement getPreparedStatement(Connection conn, String sql) throws SQLException {
        return getPreparedStatement(conn, sql, SYSTEM_DB);
    }

    public PreparedStatement getPreparedStatement(Connection conn, String sql, String database) throws SQLException {
        for (int attempt = 1; ; attempt++) {
            try {
                conn = HikariDbSource.initiateNewConnectionIfClosed(conn, database);
                return conn.prepareStatement(sql);
            } catch (SQLException e) {
                if (attempt >= MAX_RETRIES) {
                    throw e;
                }
                log.warn("Retrying prepared statement for database {}", database, e);
            }
        }
    }
}
