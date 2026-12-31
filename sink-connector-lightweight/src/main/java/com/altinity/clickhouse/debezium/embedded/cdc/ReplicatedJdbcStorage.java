package com.altinity.clickhouse.debezium.embedded.cdc;

import io.debezium.storage.jdbc.history.JdbcSchemaHistory;
import io.debezium.storage.jdbc.history.JdbcSchemaHistoryConfig;
import io.debezium.storage.jdbc.offset.JdbcOffsetBackingStore;
import io.debezium.storage.jdbc.offset.JdbcOffsetBackingStoreConfig;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Locale;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.altinity.clickhouse.sink.connector.db.ClickHouseDbConstants.CLUSTER_STR;

/** ClickHouse-specific JDBC storage settings applied before Debezium constructs its stores. */
enum ReplicatedJdbcStorage {
    OFFSET("offset.storage", JdbcOffsetBackingStore.class, "offset", JdbcOffsetBackingStoreConfig.DEFAULT_TABLE_NAME,
            "CREATE TABLE IF NOT EXISTS %s (id String, offset_key String, offset_val String, " +
                    "record_insert_ts DateTime64(3), record_insert_seq UInt64, " +
                    "_version UInt64 MATERIALIZED toUnixTimestamp64Nano(now64(9))) " +
                    "ENGINE = ReplacingMergeTree(_version) ORDER BY offset_key",
            "SELECT id, offset_key, offset_val FROM %s FINAL ORDER BY record_insert_ts, record_insert_seq"),
    HISTORY("schema.history.internal", JdbcSchemaHistory.class, "schema.history",
            JdbcSchemaHistoryConfig.PROP_TABLE_NAME.defaultValueAsString(),
            "CREATE TABLE IF NOT EXISTS %s (id String, history_data String, history_data_seq UInt32, " +
                    "record_insert_ts DateTime64(3), record_insert_seq UInt64) " +
                    "ENGINE = ReplacingMergeTree(record_insert_seq) ORDER BY id",
            "SELECT id, history_data, history_data_seq FROM %s FINAL ORDER BY record_insert_ts, record_insert_seq, id, history_data_seq");

    private static final Pattern ENGINE = Pattern.compile(
            "(?i)\\bENGINE(?:\\s*=\\s*|\\s+(?=(?:\\w*MergeTree|KeeperMap)\\b))([a-z0-9_]+)\\b");
    private static final String[] MERGE_TREES = {"MergeTree", "ReplacingMergeTree", "SummingMergeTree",
            "AggregatingMergeTree", "CollapsingMergeTree", "VersionedCollapsingMergeTree", "GraphiteMergeTree"};
    // Ignore engine-like text in quoted literals, identifiers and SQL comments.
    private static final Pattern QUOTED = Pattern.compile(
            "'(?:''|\\\\.|[^'\\\\])*'|\"(?:\"\"|\\\\.|[^\"\\\\])*\"|`(?:``|[^`])*`|--[^\\r\\n]*|/\\*.*?\\*/", Pattern.DOTALL);

    private final String storage;
    private final String className;
    private final String jdbc;
    private final String table;
    private final String defaultName;
    private final String defaultDdl;
    private final String defaultSelect;

    ReplicatedJdbcStorage(String storage, Class<?> type, String kind, String defaultName,
                          String defaultDdl, String defaultSelect) {
        this.storage = storage;
        this.className = type.getName();
        this.jdbc = storage + ".jdbc.";
        this.table = jdbc + kind + ".table.";
        this.defaultName = defaultName;
        this.defaultDdl = defaultDdl;
        this.defaultSelect = defaultSelect;
    }

    boolean usesClickHouse(Properties props) {
        String url = props.getProperty(jdbc + "url", "").trim().toLowerCase(Locale.ROOT);
        return className.equals(props.getProperty(storage, className).trim())
                && (url.startsWith("jdbc:clickhouse:") || url.startsWith("jdbc:ch:"));
    }

    void configure(Properties props) {
        if (!usesClickHouse(props)) {
            return;
        }
        String ddlKey = table + "ddl";
        String ddl = props.getProperty(ddlKey, defaultDdl);
        String sql = QUOTED.matcher(ddl).replaceAll(match -> " ".repeat(match.group().length()));
        Matcher match = ENGINE.matcher(sql);
        if (!match.find()) {
            throw new IllegalArgumentException("Replicated storage requires an explicit ClickHouse ENGINE in " + ddlKey);
        }
        String engine = match.group(1);
        if (engine.equalsIgnoreCase("KeeperMap")) {
            return;
        }

        boolean replicated = engine.regionMatches(true, 0, "Replicated", 0, "Replicated".length());
        String requested = replicated ? engine.substring("Replicated".length()) : engine;
        String family = Arrays.stream(MERGE_TREES).filter(requested::equalsIgnoreCase).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unsupported engine for replicated storage in " + ddlKey + ": " + engine));
        if (!replicated) {
            int end = match.end(1);
            int open = end;
            while (open < sql.length() && Character.isWhitespace(sql.charAt(open))) {
                open++;
            }
            String prefix = ddl.substring(0, match.start(1)) + "Replicated" + family;
            if (open < sql.length() && sql.charAt(open) == '(') {
                String rest = ddl.substring(open + 1);
                ddl = prefix + ddl.substring(end, open + 1) + CLUSTER_STR
                        + (rest.stripLeading().startsWith(")") ? "" : ", ") + rest;
            } else {
                ddl = prefix + "(" + CLUSTER_STR + ")" + ddl.substring(end);
            }
            props.setProperty(ddlKey, ddl);
        }
        if (family.equalsIgnoreCase("ReplacingMergeTree") && props.getProperty(table + "select") == null) {
            props.setProperty(table + "select", defaultSelect);
        }
        if (this == OFFSET && props.getProperty(table + "delete") == null) {
            // On ReplacingMergeTree the latest row per key wins. Avoid a DELETE between checkpoints.
            props.setProperty(table + "delete", "SELECT 1");
        }
    }

    void validate(Properties props) throws SQLException {
        if (!usesClickHouse(props)) {
            return;
        }
        // The JDBC store may point to a different endpoint or use different credentials than the sink.
        try (Connection conn = DriverManager.getConnection(props.getProperty(jdbc + "url"),
                props.getProperty(jdbc + "user"), props.getProperty(jdbc + "password"))) {
            String name = props.getProperty(table + "name", defaultName);
            int dot = name.lastIndexOf('.');
            String database = dot < 0 ? conn.getSchema() : name.substring(0, dot);
            String tableName = name.substring(dot + 1);
            String dbEngine = readEngine(conn, "SELECT engine FROM system.databases WHERE name = ?", database);
            String tableEngine = readEngine(conn, "SELECT engine FROM system.tables WHERE database = ? AND name = ?",
                    database, tableName);
            checkEngines(database, tableName, dbEngine, tableEngine);
        }
    }

    void checkEngines(String database, String tableName, String dbEngine, String tableEngine) {
        if (!"Replicated".equals(dbEngine)) {
            throw new IllegalStateException("Pre-create a Replicated database for " + storage + ": " + database);
        }
        if (tableEngine != null && !tableEngine.startsWith("Replicated") && !"KeeperMap".equals(tableEngine)) {
            throw new IllegalStateException("Migrate " + database + "." + tableName
                    + " to a replicated engine before starting " + storage + " (found " + tableEngine + ")");
        }
    }

    private static String readEngine(Connection conn, String query, String... names) throws SQLException {
        try (var statement = conn.prepareStatement(query)) {
            for (int i = 0; i < names.length; i++) {
                statement.setString(i + 1, names[i]);
            }
            try (var rows = statement.executeQuery()) {
                return rows.next() ? rows.getString(1) : null;
            }
        }
    }
}
