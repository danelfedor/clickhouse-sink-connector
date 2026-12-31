package com.altinity.clickhouse.sink.connector.db.operations;

import com.altinity.clickhouse.sink.connector.db.DBMetadata;
import com.clickhouse.data.ClickHouseDataType;
import com.google.common.annotations.VisibleForTesting;
import org.apache.kafka.connect.data.Field;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Map;

import static com.altinity.clickhouse.sink.connector.db.ClickHouseDbConstants.*;

/**
 * Class that wraps all functionality
 * related to creating tables
 * from kafka sink record.
 */
public class ClickHouseAutoCreateTable extends ClickHouseTableOperationsBase{


    private static final Logger log = LogManager.getLogger(ClickHouseAutoCreateTable.class.getName());

    public void createNewTable(ArrayList<String> primaryKey, String tableName, String databaseName, Field[] fields,
                               Connection connection, boolean isNewReplacingMergeTree,
                               boolean useReplicatedReplacingMergeTree, String rmtDeleteColumn) throws SQLException {
        if (useReplicatedReplacingMergeTree) {
            DBMetadata.requireReplicatedDatabase(connection, databaseName);
        }
        Map<String, String> colNameToDataTypeMap = this.getColumnNameToCHDataTypeMapping(fields);
        String createTableQuery = this.createTableSyntax(primaryKey, tableName, databaseName, fields, colNameToDataTypeMap,
                isNewReplacingMergeTree, useReplicatedReplacingMergeTree, rmtDeleteColumn);
        log.info(String.format("**** AUTO CREATE TABLE for database(%s), Query :%s)", databaseName, createTableQuery));
        // ToDO: need to run it before a session is created.
        DBMetadata metadata = new DBMetadata();
        metadata.executeDDLQuery(connection, createTableQuery);
    }

    /**
     * Function to generate CREATE TABLE for ClickHouse.
     *
     * @param primaryKey
     * @param columnToDataTypesMap
     * @return CREATE TABLE query
     */
    public java.lang.String createTableSyntax(ArrayList<String> primaryKey, String tableName, String databaseName, Field[] fields,
                                              Map<String, String> columnToDataTypesMap,
                                              boolean isNewReplacingMergeTreeEngine,
                                              boolean useReplicatedReplacingMergeTree,
                                              String rmtDeleteColumn) {

        StringBuilder createTableSyntax = new StringBuilder();
        if (tableName.contains(".")) {
            tableName = tableName.split("\\.")[1];
        }
        if (fields == null || fields.length == 0) {
            throw new IllegalArgumentException("Cannot create an empty table " + tableName);
        }
        createTableSyntax.append(CREATE_TABLE).append(" ").append(databaseName).append(".").append("`").append(tableName).append("`");
        createTableSyntax.append("(");
        for(Field f: fields) {
            String colName = f.name();
            String dataType = columnToDataTypesMap.get(colName);
            if (dataType == null) {
                throw new IllegalArgumentException("Missing ClickHouse type for column " + colName);
            }
            if (f.schema().isOptional() && !dataType.equalsIgnoreCase(ClickHouseDataType.JSON.name())
                    && !dataType.contains(ClickHouseDataType.Array.name()) && !dataType.startsWith("Nullable(")) {
                dataType = "Nullable(" + dataType + ")";
            }
            createTableSyntax.append("`").append(colName).append("` ").append(dataType).append(",");
        }

        if (primaryKey == null || primaryKey.isEmpty() || !isPrimaryKeyColumnPresent(primaryKey, columnToDataTypesMap)) {
            createTableSyntax.setLength(createTableSyntax.length() - 1);
            return createTableSyntax.append(")").append(keylessEngine(useReplicatedReplacingMergeTree))
                    .append(" ").append(ORDER_BY_TUPLE).append(STORAGE_POLICY).toString();
        }

        String isDeletedColumn = IS_DELETED_COLUMN;

        if(rmtDeleteColumn != null && !rmtDeleteColumn.isEmpty()) {
            isDeletedColumn = rmtDeleteColumn;
        }

        isDeletedColumn = availableColumnName(isDeletedColumn, columnToDataTypesMap.keySet());
        String versionColumn = availableColumnName(VERSION_COLUMN, columnToDataTypesMap.keySet());

        if(isNewReplacingMergeTreeEngine == true) {
            createTableSyntax.append("`").append(versionColumn).append("` ").append(VERSION_COLUMN_DATA_TYPE).append(",");
            createTableSyntax.append("`").append(isDeletedColumn).append("` ").append(IS_DELETED_COLUMN_DATA_TYPE);
        } else {
            // Append sign and version columns
            createTableSyntax.append("`").append(SIGN_COLUMN).append("` ").append(SIGN_COLUMN_DATA_TYPE).append(",");
            createTableSyntax.append("`").append(versionColumn).append("` ").append(VERSION_COLUMN_DATA_TYPE);
        }
        createTableSyntax.append(")");
        createTableSyntax.append(" ");

        if(isNewReplacingMergeTreeEngine == true ){
            if(useReplicatedReplacingMergeTree == true) {
                createTableSyntax.append(String.format("Engine=ReplicatedReplacingMergeTree(%s, %s, %s)", CLUSTER_STR, versionColumn, isDeletedColumn));
            } else
                createTableSyntax.append("Engine=ReplacingMergeTree(").append(versionColumn).append(",").append(isDeletedColumn).append(")");
        } else {
            if(useReplicatedReplacingMergeTree == true) {
                createTableSyntax.append(String.format("Engine=ReplicatedReplacingMergeTree(%s, %s)", CLUSTER_STR, versionColumn));
            } else
                createTableSyntax.append("ENGINE = ReplacingMergeTree(").append(versionColumn).append(")");
        }
        createTableSyntax.append(" ");

        String keys = String.join(",", primaryKey);
        createTableSyntax.append(PRIMARY_KEY).append("(").append(keys).append(") ")
                .append(ORDER_BY).append("(").append(keys).append(")").append(STORAGE_POLICY);
        return createTableSyntax.toString();
    }

    @VisibleForTesting
    boolean isPrimaryKeyColumnPresent(ArrayList<String> primaryKeys, Map<String, String> columnToDataTypesMap) {

        for(String primaryKey: primaryKeys) {
            if(!columnToDataTypesMap.containsKey(primaryKey)) {
                return false;
            }
        }
        return true;
    }
}
