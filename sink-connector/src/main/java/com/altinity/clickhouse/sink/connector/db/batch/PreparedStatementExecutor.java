package com.altinity.clickhouse.sink.connector.db.batch;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfigVariables;
import com.altinity.clickhouse.sink.connector.common.Metrics;
import com.altinity.clickhouse.sink.connector.common.SnowFlakeId;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseDataTypeMapper;
import com.altinity.clickhouse.sink.connector.db.DBMetadata;
import com.altinity.clickhouse.sink.connector.metadata.TableMetaDataWriter;
import com.altinity.clickhouse.sink.connector.model.BlockMetaData;
import com.altinity.clickhouse.sink.connector.model.CdcRecordState;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import com.altinity.clickhouse.sink.connector.model.KafkaMetaData;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.google.common.collect.Lists;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static com.altinity.clickhouse.sink.connector.db.batch.CdcOperation.getCdcSectionBasedOnOperation;

public class PreparedStatementExecutor {
    private static final Logger log = LogManager.getLogger(PreparedStatementExecutor.class);

    private String replacingMergeTreeDeleteColumn;

    private String signColumn;
    private String versionColumn;


    private ZoneId serverTimeZone;

    private final String databaseName;
    // This executor is scoped to a table batch. Parse each distinct type just once.
    private final Map<String, ClickHouseDataType> parsedTypes = new HashMap<>();

    public PreparedStatementExecutor(String replacingMergeTreeDeleteColumn,
                                     String signColumn, String versionColumn,
                                     String databaseName, ZoneId serverTimeZone) {
        this.replacingMergeTreeDeleteColumn = replacingMergeTreeDeleteColumn;

        this.signColumn = signColumn;
        this.versionColumn = versionColumn;
        this.serverTimeZone = serverTimeZone;
        this.databaseName = databaseName;
    }

    /**
     * Function to iterate through records and add it to JDBC prepared statement
     * batch
     *
     * @param queryToRecordsMap
     */
    public boolean addToPreparedStatementBatch(String topicName, Map<MutablePair<String, Map<String, Integer>>,
            List<ClickHouseStruct>> queryToRecordsMap, BlockMetaData bmd,
                                                     ClickHouseSinkConnectorConfig config,
                                                     Connection conn,
                                                     String tableName,
                                                     Map<String, String> columnToDataTypeMap,
                                                     DBMetadata.TABLE_ENGINE engine) throws Exception {

        boolean result = false;
        Iterator<Map.Entry<MutablePair<String, Map<String, Integer>>, List<ClickHouseStruct>>> iter = queryToRecordsMap.entrySet().iterator();
        while(iter.hasNext()) {
            Map.Entry<MutablePair<String, Map<String, Integer>>, List<ClickHouseStruct>> entry = iter.next();
            String insertQuery = entry.getKey().getKey();
            log.info(String.format("*** INSERT QUERY for Database(%s) ***: %s", databaseName, insertQuery));
            // Create Hashmap of PreparedStatement(Query) -> Set of records
            // because the data will contain a mix of SQL statements(multiple columns)

            if(false == executePreparedStatement(insertQuery, topicName, entry, bmd, config,
                    conn, tableName, columnToDataTypeMap, engine)) {
                log.error(String.format("**** ERROR: executing prepared statement for Database(%s), " +
                        "table(%s), Query(%s) ****", databaseName, tableName, insertQuery));
                result = false;
                break;
            } else {
                result = true;
            }
            if(entry.getValue().isEmpty()) {
                // All records were processed.
                iter.remove();
            }
            Metrics.updateCounters(topicName, entry.getValue().size());

        }

        return result;
    }

    private boolean addRecord(ClickHouseStruct record,
                              BlockMetaData bmd,
                              Map.Entry<MutablePair<String, Map<String, Integer>>, List<ClickHouseStruct>> entry,
                              String tableName,
                              Map<String, String> columnToDataTypeMap,
                              ClickHouseSinkConnectorConfig config,
                              PreparedStatement ps,
                              DBMetadata.TABLE_ENGINE engine) throws Exception {

        try {
            bmd.update(record);
        } catch (Exception e) {
            log.error("**** ERROR: updating Prometheus", e);
        }

        CdcRecordState cdcState = getCdcSectionBasedOnOperation(record.getCdcOperation());

        switch (cdcState) {
            case CDC_RECORD_STATE_BEFORE:
                insertPreparedStatement(entry.getKey().right, ps, record.getBeforeModifiedFields(), record, record.getBeforeStruct(),
                        true, config, columnToDataTypeMap, engine, tableName);
                break;

            case CDC_RECORD_STATE_AFTER:
                insertPreparedStatement(entry.getKey().right, ps, record.getAfterModifiedFields(), record, record.getAfterStruct(),
                        false, config, columnToDataTypeMap, engine, tableName);
                break;

            case CDC_RECORD_STATE_BOTH:
                if (record.getBeforeStruct() != null && engine != null && (engine.getEngine().equalsIgnoreCase(DBMetadata.TABLE_ENGINE.COLLAPSING_MERGE_TREE.getEngine()) ||
                        engine.getEngine().equalsIgnoreCase(DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE.getEngine()) ||
                        engine.getEngine().equalsIgnoreCase(DBMetadata.TABLE_ENGINE.REPLICATED_REPLACING_MERGE_TREE.getEngine()))) {
                    insertPreparedStatement(entry.getKey().right, ps, record.getBeforeModifiedFields(), record, record.getBeforeStruct(),
                            true, config, columnToDataTypeMap, engine, tableName);
                    // 将BEFORE行加入batch, 与后续AFTER行构成两行:
                    // Row N: 旧值+is_deleted=1 → Row N+1: 新值+is_deleted=0
                    ps.addBatch();
                }
                insertPreparedStatement(entry.getKey().right, ps, record.getAfterModifiedFields(), record, record.getAfterStruct(),
                        false, config, columnToDataTypeMap, engine, tableName);
                // AFTER行的addBatch由调用方addRecord返回后执行
                break;

            default:
                log.error("INVALID CDC RECORD STATE: {}", cdcState);
                return false;
        }

        return true;
    }

    private boolean executePreparedStatement(String insertQuery, String topicName,
                                          Map.Entry<MutablePair<String, Map<String, Integer>>, List<ClickHouseStruct>> entry,
                                          BlockMetaData bmd, ClickHouseSinkConnectorConfig config,
                                          Connection conn, String tableName, Map<String, String> columnToDataTypeMap,
                                          DBMetadata.TABLE_ENGINE engine) throws Exception {

        DBMetadata metadata = new DBMetadata();
        if (entry.getValue().isEmpty()) {
            return false;
        }
        if (entry.getValue().get(0).getCdcOperation() == ClickHouseConverter.CDC_OPERATION.TRUNCATE) {
            metadata.truncateTable(conn, databaseName, tableName);
            return true;
        }

        int batchSize = Math.toIntExact(config.getLong(ClickHouseSinkConnectorConfigVariables.BUFFER_MAX_RECORDS.toString()));
        for (List<ClickHouseStruct> batch : Lists.partition(entry.getValue(), batchSize)) {
            // Retry the failed batch before advancing to later changes or committing offsets.
            for (int attempt = 1; ; attempt++) {
                try (PreparedStatement ps = metadata.getPreparedStatement(conn, insertQuery, databaseName)) {
                    for (ClickHouseStruct record : batch) {
                        if (!addRecord(record, bmd, entry, tableName,
                                columnToDataTypeMap, config, ps, engine)) {
                            return false;
                        }
                        ps.addBatch();
                    }
                    for (int status : ps.executeBatch()) {
                        if (status == java.sql.Statement.EXECUTE_FAILED) {
                            throw new SQLException("JDBC reported a failed row in the batch");
                        }
                    }
                    break;
                } catch (Exception failure) {
                    log.error("Insert attempt {} failed for {}.{}", attempt, databaseName, tableName, failure);
                    if (attempt >= 2) {
                        Metrics.updateErrorCounters(topicName, batch.size());
                        return false;
                    }
                }
            }
        }
        return true;
    }

    /**
     * @param ps
     * @param fields
     * @param record
     */
    public void insertPreparedStatement(Map<String, Integer> columnNameToIndexMap, PreparedStatement ps, List<Field> fields,
                                        ClickHouseStruct record, Struct struct, boolean beforeSection,
                                        ClickHouseSinkConnectorConfig config,
                                        Map<String, String> columnNameToDataTypeMap,
                                        DBMetadata.TABLE_ENGINE engine, String tableName) throws Exception {


        for (Map.Entry<String, String> entry : columnNameToDataTypeMap.entrySet()) {
            String colName = entry.getKey();
            Integer index = columnNameToIndexMap.get(colName);
            if (index == null) {
                continue;
            }
            // Missing connector metadata fields are normal. Avoid throwing a DataException per row.
            Field f = struct.schema().field(colName);
            if (f == null && !colName.equals(versionColumn) && !colName.equals(signColumn)
                    && !colName.equals(replacingMergeTreeDeleteColumn)) {
                f = getFieldByColumnName(fields, colName);
            }
            // Kafka Struct.get replaces an explicit SQL NULL with the schema default.
            Object value = f == null ? null : struct.getWithoutDefault(f.name());
            if (value == null) {
                ps.setNull(index, Types.OTHER);
                continue;
            }
            Schema.Type type = f.schema().type();
            String schemaName = f.schema().name();
            if(type == Schema.Type.ARRAY) {
                schemaName = f.schema().valueSchema().type().name();
            }
            ClickHouseDataType chDataType = parsedTypes.computeIfAbsent(entry.getValue(),
                    ignored -> getClickHouseDataType(colName, columnNameToDataTypeMap));

            if(false == ClickHouseDataTypeMapper.convert(type, schemaName, value, index, ps, config, chDataType, serverTimeZone)) {
                log.error(String.format("**** DATA TYPE NOT HANDLED type(%s), name(%s), column name(%s)", type.toString(),
                        schemaName, colName));
            }
        }

        // Kafka metadata columns.
        for (KafkaMetaData metaDataColumn : KafkaMetaData.values()) {
            String metaDataColName = metaDataColumn.getColumn();
            if (config.getBoolean(ClickHouseSinkConnectorConfigVariables.STORE_KAFKA_METADATA.toString())) {
                if (columnNameToDataTypeMap.containsKey(metaDataColName)) {
                    if(columnNameToIndexMap != null && columnNameToIndexMap.containsKey(metaDataColName)) {
                        TableMetaDataWriter.addKafkaMetaData(metaDataColName, record, columnNameToIndexMap.get(metaDataColName), ps);
                    }
                }
            }
        }

        // Sign column.
        //String signColumn = this.config.getString(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_TABLE_SIGN_COLUMN);
        if(engine == DBMetadata.TABLE_ENGINE.COLLAPSING_MERGE_TREE &&
                signColumn != null)
            if (columnNameToDataTypeMap.containsKey(signColumn) && columnNameToIndexMap.containsKey(signColumn)) {
                int signColumnIndex = columnNameToIndexMap.get(signColumn);
                if (record.getCdcOperation().getOperation().equalsIgnoreCase(ClickHouseConverter.CDC_OPERATION.DELETE.getOperation())) {
                    ps.setInt(signColumnIndex, -1);
                } else if (record.getCdcOperation().getOperation().equalsIgnoreCase(ClickHouseConverter.CDC_OPERATION.UPDATE.getOperation())){
                    if(beforeSection == true) {
                        ps.setInt(signColumnIndex, - 1);
                    } else {
                        ps.setInt(signColumnIndex, 1);
                    }
                } else {
                    ps.setInt(signColumnIndex, 1);
                }

            }

        // Version column.
        //String versionColumn = this.config.getString(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_TABLE_VERSION_COLUMN);
        if ((engine == DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE ||
                engine == DBMetadata.TABLE_ENGINE.REPLICATED_REPLACING_MERGE_TREE)
                && versionColumn != null) {
            if (columnNameToDataTypeMap.containsKey(versionColumn)) {

                    if(columnNameToIndexMap.containsKey(versionColumn)) {
                        ps.setLong(columnNameToIndexMap.get(versionColumn), calculateVersionId(record, beforeSection, config));
                    }

            }
            // Sign column to mark deletes in ReplacingMergeTree
            if(this.replacingMergeTreeDeleteColumn != null && columnNameToDataTypeMap.containsKey(replacingMergeTreeDeleteColumn)) {
                if(columnNameToIndexMap.containsKey(replacingMergeTreeDeleteColumn) &&
                        config.getBoolean(ClickHouseSinkConnectorConfigVariables.IGNORE_DELETE.toString()) == false) {
                    // UPDATE的BEFORE部分(beforeSection=true)也应该标记is_deleted=1, 确保旧版本被删除
                    if (record.getCdcOperation().getOperation().equalsIgnoreCase(ClickHouseConverter.CDC_OPERATION.DELETE.getOperation())
                            || beforeSection == true) {
                        ps.setInt(columnNameToIndexMap.get(replacingMergeTreeDeleteColumn), 1);
                    } else {
                        ps.setInt(columnNameToIndexMap.get(replacingMergeTreeDeleteColumn), 0);
                    }
                }
            }
        }

        // Store raw data in JSON form.
        if (config.getBoolean(ClickHouseSinkConnectorConfigVariables.STORE_RAW_DATA.toString())) {
            String userProvidedColName = config.getString(ClickHouseSinkConnectorConfigVariables.STORE_RAW_DATA_COLUMN.toString());
            String rawDataColumnDataType = columnNameToDataTypeMap.get(userProvidedColName);
            if (columnNameToDataTypeMap.containsKey(userProvidedColName) &&  rawDataColumnDataType.contains("String")) {
                if(columnNameToIndexMap.containsKey(userProvidedColName)) {
                    TableMetaDataWriter.addRawData(struct, columnNameToIndexMap.get(userProvidedColName), ps);
                }
            }
        }
    }

    /**
     * 计算ReplacingMergeTree版本号.
     *
     * 有gtid(MySQL): version = (SnowFlakeId(ts,gtid)或gtid) + orderComponent(pos/lsn) + flag
     *   同事务内事件顺序靠pos加法定序
     *
     * 无gtid(SQL Server): version = SnowFlakeId(ts_ms, 毫秒内序号*2 + flag)  位拼接, 可反推时间戳
     *   布局: [ts_ms-EPOCH(41位)] [序号*2+flag(22位)]
     *   反推: (version >> 22) + SNOWFLAKE_EPOCH = ts_ms(毫秒)
     *   序号由 addVersion() 按"同一 ts_ms 内从 0 起递增"分配(见 DebeziumChangeEventCapture),
     *   跨毫秒的先后由高位的 ts_ms 保证, 低位只需毫秒内严格递增:
     *   AFTER(2K+1) > BEFORE(2K), 同一毫秒内超过 2^21 条变更才会回绕
     */
    static long calculateVersionId(ClickHouseStruct record, boolean beforeSection,
                                    ClickHouseSinkConnectorConfig config) {
        if (record.getGtid() != -1) {
            long base;
            if (config.getBoolean(ClickHouseSinkConnectorConfigVariables.SNOWFLAKE_ID.toString())) {
                base = SnowFlakeId.generate(record.getTs_ms(), record.getGtid(), false);
            } else {
                base = record.getGtid();
            }
            long orderComponent = 0;
            if (record.getPos() > 0) {
                orderComponent = record.getPos();
            } else if (record.getLsn() > 0) {
                orderComponent = record.getLsn();
            }
            return base + orderComponent + (beforeSection ? 0 : 1);
        }
        // Kafka Connect records bypass the embedded engine's addVersion step.
        long sequence = record.getSequenceNumber() >= 0 ? record.getSequenceNumber() : record.getKafkaOffset();
        return SnowFlakeId.generate(record.getTs_ms(), sequence * 2L + (beforeSection ? 0 : 1), false);
    }

    /**
     * Case-insensitive
     *
     * @param fields
     * @param colName
     * @return
     */
    private Field getFieldByColumnName(List<Field> fields, String colName) {
        if (fields == null) return null;
        Field matchingField = null;
        for (Field f : fields) {
            if (f.name().equalsIgnoreCase(colName)) {
                matchingField = f;
                break;
            }
        }
        return matchingField;
    }

    public ClickHouseDataType getClickHouseDataType(String columnName, Map<String, String> columnNameToDataTypeMap) {

        ClickHouseDataType chDataType = null;
        try {
            String columnDataType = columnNameToDataTypeMap.get(columnName);
            ClickHouseColumn column = ClickHouseColumn.of(columnName, columnDataType);

            if(column != null) {
                chDataType = column.getDataType();
            }
        } catch(Exception e) {
            log.debug("Unknown data type ", chDataType);
        }

        return chDataType;
    }


}
