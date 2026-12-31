package com.altinity.clickhouse.sink.connector.db;

import java.util.Set;

public class ClickHouseDbConstants {

    public static String availableColumnName(String name, Set<String> sourceColumns) {
        while (sourceColumns.contains(name)) {
            name = "__" + name;
        }
        return name;
    }

    // A constant sorting key on ReplacingMergeTree would merge every row into one.
    public static String keylessEngine(boolean replicated) {
        return replicated ? " Engine=ReplicatedMergeTree(" + CLUSTER_STR + ")" : " Engine=MergeTree";
    }

    public static final String ALTER_TABLE = "ALTER TABLE";
    public static final String ALTER_TABLE_ADD_COLUMN = "add column";
    public static final String ALTER_TABLE_DELETE_COLUMN = "delete column";


    public static final String VERSION_COLUMN = "_version";
    public static final String VERSION_COLUMN_DATA_TYPE = "UInt64";
    public static final String CLUSTER_STR = "'/clickhouse/tables/{uuid}/{shard}', '{replica}'";

    public static final String IS_DELETED_COLUMN = "is_deleted";
    public static final String IS_DELETED_COLUMN_DATA_TYPE = "UInt8";

    public static final String SIGN_COLUMN = "_sign";
    public static final String SIGN_COLUMN_DATA_TYPE = "Int8";

    public static final String CREATE_TABLE = "CREATE TABLE IF NOT EXISTS";

    public static final String NULL = "NULL";
    public static final String NOT_NULL = "NOT NULL";

    public static final String PRIMARY_KEY = "PRIMARY KEY";

    public static final String ORDER_BY = "ORDER BY";

    public static final String ORDER_BY_TUPLE = "ORDER BY tuple()";

    private static final String OFFSET_TABLE_COLUMNS = CREATE_TABLE + " %s (`_topic` String, `_partition` UInt64, "
            + "`_offset` SimpleAggregateFunction(max, UInt64)) ENGINE = ";
    private static final String OFFSET_TABLE_ORDER = " ORDER BY (_topic, _partition)";
    public static final String OFFSET_TABLE_CREATE_SQL = OFFSET_TABLE_COLUMNS + "AggregatingMergeTree" + OFFSET_TABLE_ORDER;
    public static final String REPLICATED_OFFSET_ENGINE = "ReplicatedAggregatingMergeTree";
    public static final String REPLICATED_OFFSET_TABLE_CREATE_SQL = OFFSET_TABLE_COLUMNS
            + REPLICATED_OFFSET_ENGINE + "(" + CLUSTER_STR + ")" + OFFSET_TABLE_ORDER;

    public static final String CHECK_DB_EXISTS_SQL = "SELECT name from system.databases where name='%s'";

    public static final String STORAGE_POLICY = " SETTINGS storage_policy = 'policy_1', allow_nullable_key = 1";
}
