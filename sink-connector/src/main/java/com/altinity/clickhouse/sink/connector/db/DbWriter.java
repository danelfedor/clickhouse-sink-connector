package com.altinity.clickhouse.sink.connector.db;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfigVariables;
import com.altinity.clickhouse.sink.connector.db.operations.ClickHouseAutoCreateTable;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import io.debezium.storage.jdbc.offset.JdbcOffsetBackingStoreConfig;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.kafka.connect.data.Field;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;

import static com.altinity.clickhouse.sink.connector.db.ClickHouseDbConstants.IS_DELETED_COLUMN;
import static io.debezium.storage.jdbc.offset.JdbcOffsetBackingStoreConfig.OFFSET_STORAGE_PREFIX;

/**
 * Class that abstracts all functionality
 * related to interacting with Clickhouse DB.
 */
public class DbWriter extends BaseDbWriter {
    //ClickHouseNode server;
    private static final Logger log = LogManager.getLogger(ClickHouseSinkConnectorConfig.class);

    private final String tableName;

    // Map of column names to data types.
    private Map<String, String> columnNameToDataTypeMap = new LinkedHashMap<>();

    @Getter
    @Setter
    private DBMetadata.TABLE_ENGINE engine;

    private final ClickHouseSinkConnectorConfig config;

    // CollapsingMergeTree
    @Getter
    @Setter
    private String signColumn = null;

    @Getter
    @Setter
    // ReplacingMergeTree
    private String versionColumn = null;

    @Getter
    @Setter
    // Delete column for ReplacingMergeTree
    private String replacingMergeTreeDeleteColumn = null;

    /**
     * IMPORTANT: The logic to identify the new replacing mergetree
     * table which lets you specify the is_deleted column in
     * the CREATE TABLE DEFINITION and ClickHouse
     * will delete the rows where the is_deleted column is set to 1.
     */

    public DbWriter(
            String hostName,
            Integer port,
            String database,
            String tableName,
            String userName,
            String password,
            ClickHouseSinkConnectorConfig config,
            ClickHouseStruct record,
            Connection connection
    )  {
        // Base class initiates connection using JDBC.
        super(hostName, port, database, userName, password, config, connection);
        this.tableName = tableName;

        this.config = config;

        try {
            DBMetadata metadata = new DBMetadata();
            this.conn = HikariDbSource.initiateNewConnectionIfClosed(this.conn, database);
            // Order of the column names and the data type has to match.
            this.columnNameToDataTypeMap = metadata.getColumnsDataTypesForTable(tableName, this.conn, database, config);

            MutablePair<DBMetadata.TABLE_ENGINE, String> response = metadata.getTableEngineUsingSystemTables(this.conn, database, tableName);
            this.engine = response.getLeft();

            long taskId = this.config.getLong(ClickHouseSinkConnectorConfigVariables.TASK_ID.toString());
            //ToDO: Is this a reliable way of checking if the table exists already.
            if (this.engine == null) {
                if (this.config.getBoolean(ClickHouseSinkConnectorConfigVariables.AUTO_CREATE_TABLES.toString())) {
                    log.info(String.format("**** Task(%s), AUTO CREATE TABLE (%s) Database(%s) *** ",taskId, tableName,
                            database));
                    ClickHouseAutoCreateTable act = new ClickHouseAutoCreateTable();
                    try {
                        Field[] fields = null;
                        if(record.getAfterStruct() != null) {
                            fields = record.getAfterStruct().schema().fields().toArray(new Field[0]);
                        } else if(record.getBeforeStruct() != null) {
                            fields = record.getBeforeStruct().schema().fields().toArray(new Field[0]);
                        }
                        boolean useReplicatedReplacingMergeTree = this.config.getBoolean(
                                ClickHouseSinkConnectorConfigVariables.AUTO_CREATE_TABLES_REPLICATED.toString());
                        act.createNewTable(record.getPrimaryKey(), tableName, database, fields, this.conn,
                                true, useReplicatedReplacingMergeTree, IS_DELETED_COLUMN);
                    } catch (Exception e) {
                        log.error(String.format("**** Error creating table(%s), database(%s) ***",tableName, database), e);
                    }
                } else {
                    log.error("********* AUTO CREATE DISABLED, Table does not exist, please enable it by setting auto.create.tables=true");
                }

                this.columnNameToDataTypeMap = new DBMetadata().getColumnsDataTypesForTable(tableName, this.conn, database, config);
                response = metadata.getTableEngineUsingSystemTables(this.conn, database, tableName);
                this.engine = response.getLeft();
            }

            applyEngineMetadata(response);
        } catch(Exception e) {
            log.error("***** DBWriter error initializing ****", e);
        }
    }

    private void applyEngineMetadata(MutablePair<DBMetadata.TABLE_ENGINE, String> response) {
        engine = response.getLeft();
        versionColumn = null;
        replacingMergeTreeDeleteColumn = null;
        signColumn = null;
        String arguments = response.getRight();
        if (arguments == null) {
            return;
        }
        if (engine == DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE ||
                engine == DBMetadata.TABLE_ENGINE.REPLICATED_REPLACING_MERGE_TREE) {
            String[] columns = arguments.split(",", 2);
            versionColumn = columns[0].trim();
            // A one-argument engine can have an ordinary source column named is_deleted.
            if (columns.length == 2) {
                replacingMergeTreeDeleteColumn = columns[1].trim();
            }
        } else if (engine != null && engine.isCollapsing()) {
            signColumn = arguments;
        }
    }

    public String getOffsetStorageDatabaseName() {

        String offsetSchemaHistoryTable = null;
        try {
            offsetSchemaHistoryTable = config.getString(OFFSET_STORAGE_PREFIX  + JdbcOffsetBackingStoreConfig.PROP_TABLE_NAME.name());
        } catch(Exception e) {
            log.error("***** Error retrieving offset store configuration ****", e);
        }
        if(offsetSchemaHistoryTable == null || offsetSchemaHistoryTable.isEmpty() == true) {
            log.warn("Skipping creating offset schema history table as the query was not provided in configuration");
            return null;
        }
        String offsetStorageDatabaseNameArray[] = offsetSchemaHistoryTable.split("\\.");
        if(offsetStorageDatabaseNameArray.length != 2) {
            log.warn("Skipping creating offset schema history table as the query was not provided in configuration");
            return null;
        }
        String offsetStorageDatabaseName = offsetStorageDatabaseNameArray[0];
        String offsetStorageTableName = offsetStorageDatabaseNameArray[1];

        return offsetStorageDatabaseName;
    }


    public void updateColumnNameToDataTypeMap() throws SQLException {
        this.columnNameToDataTypeMap = new DBMetadata().getColumnsDataTypesForTable(tableName, this.conn, database, config);
        MutablePair<DBMetadata.TABLE_ENGINE, String> response = new DBMetadata().getTableEngineUsingSystemTables(this.conn, database, tableName);
        applyEngineMetadata(response);
    }

    public boolean wasTableMetaDataRetrieved() {
        if (engine == null || columnNameToDataTypeMap == null || columnNameToDataTypeMap.isEmpty()) {
            return false;
        }
        if (config.getBoolean(ClickHouseSinkConnectorConfigVariables.AUTO_CREATE_TABLES_REPLICATED.toString())
                && !engine.isReplicated()) {
            throw new IllegalStateException("Expected a replicated engine for " + database + "." + tableName
                    + ", found " + engine.getEngine() + ". Migrate the table before resuming replication.");
        }
        return true;
    }

    public Map<String, String> getColumnNameToDataTypeMap() {
        return this.columnNameToDataTypeMap;
    }

    public String getTableName() {
        return this.tableName;
    }

    public String getDatabaseName() {
        return this.database;
    }

}
