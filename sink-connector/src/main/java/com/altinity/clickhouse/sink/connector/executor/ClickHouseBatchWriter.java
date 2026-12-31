package com.altinity.clickhouse.sink.connector.executor;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfigVariables;
import com.altinity.clickhouse.sink.connector.common.Metrics;
import com.altinity.clickhouse.sink.connector.common.Utils;
import com.altinity.clickhouse.sink.connector.db.BaseDbWriter;
import com.altinity.clickhouse.sink.connector.db.DbKafkaOffsetWriter;
import com.altinity.clickhouse.sink.connector.db.DbWriter;
import com.altinity.clickhouse.sink.connector.db.batch.GroupInsertQueryWithBatchRecords;
import com.altinity.clickhouse.sink.connector.db.batch.PreparedStatementExecutor;
import com.altinity.clickhouse.sink.connector.model.BlockMetaData;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import com.altinity.clickhouse.sink.connector.model.DBCredentials;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.Connection;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class ClickHouseBatchWriter {

    private final ClickHouseSinkConnectorConfig config;

    // For insert batch the database connection has to be the same.
    // Create a map of database name to ClickHouseConnection.
    private Map<String, Connection> databaseToConnectionMap = new HashMap<>();
    
    private static final Logger log = LogManager.getLogger(ClickHouseBatchWriter.class);

    // Map of topic names to table names.
    private final Map<String, String> topic2TableMap;

    // Map of topic name to CLickHouseConnection instance(DbWriter)
    private Map<String, DbWriter> topicToDbWriterMap;


    private DBCredentials dbCredentials;
    private Map<String, String> databaseOverrideMap = new HashMap<>();

    public ClickHouseBatchWriter(
                                   ClickHouseSinkConnectorConfig config,
                                   Map<String, String> topic2TableMap, Map<String, DbWriter> topicToDbWriterMap) {
        this.config = config;
        if (topic2TableMap == null) {
            this.topic2TableMap = new HashMap();
        } else {
            this.topic2TableMap = topic2TableMap;
        }
        if (topicToDbWriterMap == null) {
            this.topicToDbWriterMap = new HashMap<>();
        } else {
            this.topicToDbWriterMap = topicToDbWriterMap;
        }

        this.dbCredentials = parseDBConfiguration();

        try {
            this.databaseOverrideMap = Utils.parseSourceToDestinationDatabaseMap(this.config.
                    getString(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_DATABASE_OVERRIDE_MAP.toString()));
        } catch (Exception e) {
            log.error("Error parsing database override map" + e);
        }
    }

    // Function to check if we have already stored a ClickHouseConnection
    // in the databaseToConnectionMap.
    private Connection getClickHouseConnection(String databaseName) {
        if (this.databaseToConnectionMap.containsKey(databaseName)) {
            return this.databaseToConnectionMap.get(databaseName);
        }

        String jdbcUrl = BaseDbWriter.getConnectionString(this.dbCredentials.getHostName(),
                this.dbCredentials.getPort(), databaseName);

        Connection conn = BaseDbWriter.createConnection(jdbcUrl, BaseDbWriter.DATABASE_CLIENT_NAME,
                this.dbCredentials.getUserName(), this.dbCredentials.getPassword(), databaseName, config);

        if (conn != null) {
            this.databaseToConnectionMap.put(databaseName, conn);
        }
        return conn;
    }

    private DBCredentials parseDBConfiguration() {
        DBCredentials dbCredentials = new DBCredentials();

        dbCredentials.setHostName(config.getString(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_URL.toString()));
        dbCredentials.setPort(config.getInt(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_PORT.toString()));
        dbCredentials.setUserName(config.getString(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_USER.toString()));
        dbCredentials.setPassword(config.getString(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_PASS.toString()));

        return dbCredentials;
    }

    /** Write synchronously. The Debezium consumer acknowledges the entire batch after all writes and DDL succeed. */
    public void persistRecords(List<ClickHouseStruct> records) throws InterruptedException {
        Map<String, List<ClickHouseStruct>> byTopic = new LinkedHashMap<>();
        for (ClickHouseStruct record : records) {
            byTopic.computeIfAbsent(record.getTopic(), ignored -> new ArrayList<>()).add(record);
        }
        for (Map.Entry<String, List<ClickHouseStruct>> entry : byTopic.entrySet()) {
            boolean success;
            try {
                success = processRecordsByTopic(entry.getKey(), entry.getValue());
            } catch (InterruptedException interrupted) {
                throw interrupted;
            } catch (Exception failure) {
                throw new ConnectException("ClickHouse write failed for topic " + entry.getKey(), failure);
            }
            if (!success) {
                throw new ConnectException("ClickHouse write failed for topic " + entry.getKey());
            }
        }
    }

    /**
     * Function to retrieve table name from topic name
     *
     * @param topicName
     * @return Table Name
     */
    public String getTableFromTopic(String topicName) {
        String tableName = null;

        if (this.topic2TableMap.containsKey(topicName) == false) {
            tableName = Utils.getTableNameFromTopic(topicName);
            this.topic2TableMap.put(topicName, tableName);
        } else {
            tableName = this.topic2TableMap.get(topicName);
        }

        return tableName;
    }

    public DbWriter getDbWriterForTable(String topicName, String tableName, String databaseName,
                                        ClickHouseStruct record, Connection connection) {
        DbWriter writer = null;

        if (this.topicToDbWriterMap.containsKey(topicName)) {
            writer = this.topicToDbWriterMap.get(topicName);
            return writer;
        }

        writer = new DbWriter(this.dbCredentials.getHostName(), this.dbCredentials.getPort(),
                databaseName, tableName, this.dbCredentials.getUserName(),
                this.dbCredentials.getPassword(), this.config, record, connection);
        this.topicToDbWriterMap.put(topicName, writer);
        return writer;
    }

    /**
     * Function to return ClickHouse server timezone.
     * @return
     */
    public ZoneId getServerTimeZone(ClickHouseSinkConnectorConfig config) {

        String userProvidedTimeZone = config.getString(ClickHouseSinkConnectorConfigVariables
                .CLICKHOUSE_DATETIME_TIMEZONE.toString());
        // Validate if timezone string is valid.
        ZoneId userProvidedTimeZoneId = null;
        try {
            if(!userProvidedTimeZone.isEmpty()) {
                userProvidedTimeZoneId = ZoneId.of(userProvidedTimeZone);
            }
        } catch (Exception e){
            log.error("**** Error parsing user provided timezone:"+ userProvidedTimeZone + e.toString());
        }

        if(userProvidedTimeZoneId != null) {
            return userProvidedTimeZoneId;
        }
        return ZoneId.of("UTC");
    }
    /**
     * Function to process records
     *
     * @param topicName
     * @param records
     */
    boolean processRecordsByTopic(String topicName, List<ClickHouseStruct> records) throws Exception {

        boolean result = false;
        //The user parameter will override the topic mapping to table.
        String tableName = getTableFromTopic(topicName);
        // Note: getting records.get(0) is safe as the topic name is same for all records.
        ClickHouseStruct firstRecord =  records.get(0);

        String databaseName = firstRecord.getDatabase();

        // Check if user has overridden the database name.
        if(this.databaseOverrideMap.containsKey(firstRecord.getDatabase()))
            databaseName = this.databaseOverrideMap.get(firstRecord.getDatabase());

        Connection databaseConn = getClickHouseConnection(databaseName);
        if (databaseConn == null) {
            return false;
        }

        DbWriter writer = getDbWriterForTable(topicName, tableName, databaseName, firstRecord, databaseConn);
        if (writer == null) {
            log.error("No writer for {}.{}", databaseName, tableName);
            return false;
        }
        if (!writer.wasTableMetaDataRetrieved()) {
            writer.updateColumnNameToDataTypeMap();
            if (!writer.wasTableMetaDataRetrieved()) {
                log.error("Missing metadata for {}.{}", databaseName, tableName);
                return false;
            }
        }
        PreparedStatementExecutor preparedStatementExecutor = new PreparedStatementExecutor(
                writer.getReplacingMergeTreeDeleteColumn(), writer.getSignColumn(), writer.getVersionColumn(),
                writer.getDatabaseName(), getServerTimeZone(this.config));

        // Step 1: The Batch Insert with preparedStatement in JDBC
        // works by forming the Query and then adding records to the Batch.
        // This step creates a Map of Query -> Records(List of ClickHouseStruct)
        Map<MutablePair<String, Map<String, Integer>>, List<ClickHouseStruct>> queryToRecordsMap = new LinkedHashMap<>();
        Map<TopicPartition, Long> partitionToOffsetMap = new HashMap<>();
        result = new GroupInsertQueryWithBatchRecords().groupQueryWithRecords(records, queryToRecordsMap,
                partitionToOffsetMap, this.config,tableName, writer.getDatabaseName(), writer.getConnection(),
                writer.getColumnNameToDataTypeMap());

        if (!result) {
            return false;
        }
        BlockMetaData bmd = new BlockMetaData();
        long maxBufferSize = this.config.getLong(ClickHouseSinkConnectorConfigVariables.BUFFER_MAX_RECORDS.toString());

        // Step 2: Create a PreparedStatement and add the records to the batch.
        // In DBWriter, the queryToRecordsMap is converted to PreparedStatement and added to the batch.
        // The batch is then executed and the records are flushed to ClickHouse.
        result = flushRecordsToClickHouse(topicName, writer, queryToRecordsMap, bmd, maxBufferSize, preparedStatementExecutor);

        if (!result) {
            return false;
        }

        if (this.config.getBoolean(ClickHouseSinkConnectorConfigVariables.ENABLE_KAFKA_OFFSET.toString())) {
            log.info("***** KAFKA OFFSET MANAGEMENT ENABLED *****");
            DbKafkaOffsetWriter dbKafkaOffsetWriter = new DbKafkaOffsetWriter(dbCredentials.getHostName(),
                    dbCredentials.getPort(), dbCredentials.getDatabase(),
                    "topic_offset_metadata", dbCredentials.getUserName(), dbCredentials.getPassword(),
                    this.config, databaseConn);
            dbKafkaOffsetWriter.insertTopicOffsetMetadata(partitionToOffsetMap);
        }

        return result;
    }

    /**
     * Function that flushes records to ClickHouse if
     * there are minimum records or if the flush timeout has reached.
     * @param writer
     * @param queryToRecordsMap
     * @return
     */
    private boolean flushRecordsToClickHouse(String topicName, DbWriter writer,
                                             Map<MutablePair<String, Map<String, Integer>>,
                                                     List<ClickHouseStruct>> queryToRecordsMap, BlockMetaData bmd,
                                             long maxBufferSize, PreparedStatementExecutor preparedStatementExecutor) throws Exception {

        boolean result = false;

        synchronized (queryToRecordsMap) {
            result = preparedStatementExecutor.addToPreparedStatementBatch(topicName, queryToRecordsMap, bmd, config, writer.getConnection(),
                    writer.getTableName(), writer.getColumnNameToDataTypeMap(), writer.getEngine());

        }
        try {
            Metrics.updateMetrics(bmd);
        } catch(Exception e) {
            log.error("****** Error updating Metrics ******");
        }
        //result = true;

        return result;
    }

}
