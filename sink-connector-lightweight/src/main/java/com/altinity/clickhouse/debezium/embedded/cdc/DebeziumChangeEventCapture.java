package com.altinity.clickhouse.debezium.embedded.cdc;

import com.altinity.clickhouse.debezium.embedded.common.PropertiesHelper;
import com.altinity.clickhouse.debezium.embedded.config.SinkConnectorLightWeightConfig;
import com.altinity.clickhouse.debezium.embedded.ddl.parser.MySQLDDLParserService;
import com.altinity.clickhouse.debezium.embedded.parser.DebeziumRecordParserService;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfigVariables;
import com.altinity.clickhouse.sink.connector.common.Metrics;
import com.altinity.clickhouse.sink.connector.db.BaseDbWriter;
import com.altinity.clickhouse.sink.connector.db.DBMetadata;
import com.altinity.clickhouse.sink.connector.db.DbWriter;
import com.altinity.clickhouse.sink.connector.db.operations.ClickHouseAlterTable;
import com.altinity.clickhouse.sink.connector.executor.ClickHouseBatchExecutor;
import com.altinity.clickhouse.sink.connector.executor.ClickHouseBatchRunnable;
import com.altinity.clickhouse.sink.connector.executor.ClickHouseBatchWriter;
import com.altinity.clickhouse.sink.connector.executor.DebeziumOffsetManagement;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import com.altinity.clickhouse.sink.connector.model.DBCredentials;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.debezium.embedded.Connect;
import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.spi.OffsetCommitPolicy;
import lombok.Getter;
import lombok.Setter;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
/**
 * Setup Debezium engine with the configuration passed by the user
 * Create a separate thread pool to read the records
 * that are inserted from the setup function.
 */
public class DebeziumChangeEventCapture {

    private static final Logger log = LogManager.getLogger(DebeziumChangeEventCapture.class);

    private ClickHouseBatchExecutor executor;

    // Records grouped by Topic Name
    private LinkedBlockingQueue<List<ClickHouseStruct>> records;
    final ExecutorService singleThreadDebeziumEventExecutor;
    final ConcurrentHashMap<String, DbWriter> topicToDbWriterMap;
    DebeziumEngine<ChangeEvent<SourceRecord, SourceRecord>> engine;
    ClickHouseBatchWriter singleThreadedWriter;

    DebeziumJdbcStorageOperations debeziumJdbcStorageOperations;

    BaseDbWriter writer;
    Connection systemDbConnection;

    @Getter
    @Setter
    private String lastIgnoredDDL;
    public DebeziumChangeEventCapture() {
        singleThreadDebeziumEventExecutor = Executors.newFixedThreadPool(1);
        this.debeziumJdbcStorageOperations = new DebeziumJdbcStorageOperations();
        topicToDbWriterMap = new ConcurrentHashMap<>();
    }

    public static int MAX_RETRIES = 25;
    public static int SLEEP_TIME = 10000;

    public int numRetries = 0;

    /**
     *
     * @param props
     * @param debeziumRecordParserService
     * @param config
     * @throws IOException
     * @throws ClassNotFoundException
     */
    public void setupDebeziumEventCapture(Properties props, DebeziumRecordParserService debeziumRecordParserService,
                                          ClickHouseSinkConnectorConfig config) throws IOException, ClassNotFoundException {

        boolean replicated = config.getBoolean(ClickHouseSinkConnectorConfigVariables.AUTO_CREATE_TABLES_REPLICATED.toString());
        DebeziumJdbcStorageOperations.configureStorage(props, replicated);
        Class.forName("com.clickhouse.jdbc.ClickHouseDriver");
        if (replicated) {
            try {
                DebeziumJdbcStorageOperations.validateReplicatedStorage(props);
            } catch (SQLException failure) {
                throw new ConnectException("Cannot validate replicated Debezium storage", failure);
            }
        }

        if (writer == null) {
            systemDbConnection = setSystemDbConnection(parseDBConfiguration(config), config);
        } else {
            systemDbConnection = writer.getConnection();
        }
        if (!replicated && ReplicatedJdbcStorage.OFFSET.usesClickHouse(props)) {
            try {
                debeziumJdbcStorageOperations.createDatabaseForDebeziumStorage(systemDbConnection, props);
            } catch (SQLException e) {
                log.error("Error creating Debezium storage database", e);
            }
        }

        // Validate replica prerequisites before starting any writer. Reuse the writer on retries.
        if (executor == null && singleThreadedWriter == null) {
            setupProcessingThread(config);
        }
        // Create the engine with this configuration ...
        try {
            DebeziumEngine.Builder<ChangeEvent<SourceRecord, SourceRecord>> changeEventBuilder = DebeziumEngine.create(Connect.class);

            changeEventBuilder.using(props);
            changeEventBuilder.notifying(new DebeziumEngine.ChangeConsumer<ChangeEvent<SourceRecord, SourceRecord>>() {
                @Override
                public void handleBatch(List<ChangeEvent<SourceRecord, SourceRecord>> list,
                                        DebeziumEngine.RecordCommitter<ChangeEvent<SourceRecord, SourceRecord>> recordCommitter) throws InterruptedException {
                        processChangeRecord(props, list, debeziumRecordParserService, config, recordCommitter);
                }
            });
            this.engine = changeEventBuilder
                    .using(new DebeziumConnectorCallback()).using(new DebeziumEngine.CompletionCallback() {
                        @Override
                        public void handle(boolean b, String s, Throwable throwable) {
                            if (b == false) {

                                log.error("Error starting connector" + throwable + " Message:" + s);
                                if(throwable != null && throwable.getCause() != null && throwable.getCause().getLocalizedMessage() != null)
                                    log.error("Error stating connector: Cause" + throwable.getCause().getLocalizedMessage());

                                log.error("Retrying - try number:" + numRetries);
                                if (!singleThreadDebeziumEventExecutor.isShutdown() && numRetries++ < MAX_RETRIES) {
                                    try {
                                        Thread.sleep(SLEEP_TIME);
                                    } catch (InterruptedException e) {
                                        log.error("Error sleeping", e);
                                        throw new RuntimeException(e);
                                    }
                                    try {
                                        if (!singleThreadDebeziumEventExecutor.isShutdown()) {
                                            setupDebeziumEventCapture(props, debeziumRecordParserService, config);
                                        }
                                    } catch (IOException | ClassNotFoundException e) {
                                        log.error("Error setting up debezium event capture", e);
                                        throw new RuntimeException(e);
                                    }
                                }
                            }
                            log.debug("Completion callback");
                        }

                    }).using(
                            new DebeziumEngine.ConnectorCallback() {
                                @Override
                                public void connectorStarted() {
                                    ReplicationStatusSingleton.getInstance().setIsReplicationRunning(true);
                                    log.debug("Connector started");
                                    // JdbcSchemaHistory owns creation on its configured JDBC endpoint.
                                    if (ReplicatedJdbcStorage.OFFSET.usesClickHouse(props)) {
                                        try (Connection storage = DebeziumJdbcStorageOperations.openOffsetConnection(props)) {
                                            debeziumJdbcStorageOperations.createViewForShowReplicaStatus(storage, config, props);
                                        } catch (Exception e) {
                                            log.error("Error creating view for replica status", e);
                                        }
                                    }
                                }

                                @Override
                                public void connectorStopped() {
                                    ReplicationStatusSingleton.getInstance().setIsReplicationRunning(false);
                                    log.debug("Connector stopped");
                                }
                            }
                    )
                    //.build();
                    .using(OffsetCommitPolicy.always()).build();
            singleThreadDebeziumEventExecutor.submit(() -> {
                Thread.currentThread().setName("Sink connector Debezium Event Thread");
                try {
                    engine.run();
                } catch (Exception e) {
                    log.error("Debezium event capture starting Exception", e);
                }

            });
            //engine.run();

        } catch (Exception failure) {
            if (executor != null) {
                executor.shutdownNow();
            }
            if (engine != null) {
                engine.close();
            }
            throw new ConnectException("Cannot initialize Debezium engine", failure);
        }

    }

    /**
     * Setup Debezium engine
     *
     * @param props
     * @param debeziumRecordParserService
     */
    public void setup(Properties props, DebeziumRecordParserService debeziumRecordParserService,
                      boolean forceStart) throws IOException, ClassNotFoundException {

        // Check if max queue size was defined by the user.
        if(props.getProperty(ClickHouseSinkConnectorConfigVariables.MAX_QUEUE_SIZE.toString()) != null) {
            int maxQueueSize = Integer.parseInt(props.getProperty(ClickHouseSinkConnectorConfigVariables.MAX_QUEUE_SIZE.toString()));
            this.records = new LinkedBlockingQueue<>(maxQueueSize);
        } else {
            this.records = new LinkedBlockingQueue<>();
        }

        try {
            if (props.getProperty(ClickHouseSinkConnectorConfigVariables.ERRORS_MAX_RETRIES.toString()) != null) {
                Integer maxRetries = Integer.parseInt(props.getProperty(ClickHouseSinkConnectorConfigVariables.ERRORS_MAX_RETRIES.toString()));
                DBMetadata.setMaxRetries(maxRetries);
            }
        }
        catch(Exception e) {
            log.error("Error retrieving max retries", e);
        }
        ClickHouseSinkConnectorConfig config = new ClickHouseSinkConnectorConfig(PropertiesHelper.toMap(props));
        Metrics.initialize(props.getProperty(ClickHouseSinkConnectorConfigVariables.ENABLE_METRICS.toString()),
                props.getProperty(ClickHouseSinkConnectorConfigVariables.METRICS_ENDPOINT_PORT.toString()));

        // Start debezium event loop if its requested from REST API.
        if(!config.getBoolean(ClickHouseSinkConnectorConfigVariables.SKIP_REPLICA_START.toString()) || forceStart) {
            try {
                setupDebeziumEventCapture(props, debeziumRecordParserService, config);
            } catch (IOException | ClassNotFoundException | RuntimeException failure) {
                Metrics.stop();
                throw failure;
            }
        } else {
            log.info(ClickHouseSinkConnectorConfigVariables.SKIP_REPLICA_START.toString() + " variable set to true, Replication is skipped, use sink-connector-client to start replication");
        }
    }

    public boolean hasEngine() {
        return engine != null;
    }

    public void stop() throws IOException {
        // The engine occupies the executor until close() signals the polling loop to exit.
        singleThreadDebeziumEventExecutor.shutdown();
        try {
            if (engine != null) {
                engine.close();
            }
        } finally {
            if (executor != null) {
                executor.shutdown();
            }
            try {
                if (!singleThreadDebeziumEventExecutor.awaitTermination(60, TimeUnit.SECONDS)) {
                    throw new IOException("Timed out waiting for the Debezium engine to stop");
                }
                if (executor != null && !executor.awaitTermination(60, TimeUnit.SECONDS)) {
                    throw new IOException("Timed out waiting for the ClickHouse writer to stop");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while stopping the connector", interrupted);
            } finally {
                Metrics.stop();
            }
        }
    }

    DBCredentials parseDBConfiguration(ClickHouseSinkConnectorConfig config) {
        DBCredentials dbCredentials = new DBCredentials();

        dbCredentials.setHostName(config.getString(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_URL.toString()));
        dbCredentials.setPort(config.getInt(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_PORT.toString()));
        dbCredentials.setUserName(config.getString(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_USER.toString()));
        dbCredentials.setPassword(config.getString(ClickHouseSinkConnectorConfigVariables.CLICKHOUSE_PASS.toString()));
        dbCredentials.setDatabase("system");

        return dbCredentials;
    }

    /**
     * Function to perform DDL operation on the main thread.
     * @param DDL DDL to be executed.
     * @param props
     * @param sr
     * @param config
     */
    private void performDDLOperation(String DDL, Properties props, SourceRecord sr,
                                     ClickHouseSinkConnectorConfig config,
                                     DebeziumEngine.RecordCommitter<ChangeEvent<SourceRecord, SourceRecord>>
                                             recordCommitter, ChangeEvent<SourceRecord, SourceRecord> cdcRecord,
                                     boolean lastRecordInBatch) throws InterruptedException {
        boolean synchronous = config.getBoolean(ClickHouseSinkConnectorConfigVariables.SINGLE_THREADED.toString());
        String databaseName = getDatabaseName(sr);

        StringBuffer clickHouseQuery = new StringBuffer();
        AtomicBoolean isDropOrTruncate = new AtomicBoolean(false);
        MySQLDDLParserService mySQLDDLParserService = new MySQLDDLParserService(writer, config, databaseName);
        mySQLDDLParserService.parseSql(DDL, "", clickHouseQuery, isDropOrTruncate);

        if (checkIfDDLNeedsToBeIgnored(DDL,props, sr, isDropOrTruncate)) {
            log.info("Ignored Source DB DDL: " + DDL + " Snapshot:" + isSnapshotDDL(sr));
            return;
        }

        log.info("Executed Source DB DDL: " + DDL + " Snapshot:" + isSnapshotDDL(sr));
        // Add max retries of 10
        // Add sleep time of 10 seconds
        int MAX_DDL_RETRIES = 10;
        int SLEEP_TIME = 10000;
        int numRetries = 0;

        // Check if configuration is set to retry DDL
        String retryDDL = props.getProperty(SinkConnectorLightWeightConfig.DDL_RETRY.toString());
        boolean retryDDLProperty = retryDDL != null && retryDDL.equalsIgnoreCase("true");

        while(true) {
            try {
                if (config.getBoolean(ClickHouseSinkConnectorConfigVariables.AUTO_CREATE_TABLES_REPLICATED.toString())
                        && clickHouseQuery.toString().startsWith("CREATE TABLE")) {
                    String target = mySQLDDLParserService.getTargetDatabase();
                    DBMetadata.requireReplicatedDatabase(writer.getConnection(), target);
                    // CREATE TABLE ... AS inherits the source table's engine.
                    String copySource = mySQLDDLParserService.getCopySource();
                    if (copySource != null) {
                        var engine = new DBMetadata().getTableEngineUsingSystemTables(writer.getConnection(), target, copySource).left;
                        if (engine == null || !engine.isReplicated()) {
                            throw new SQLException("Cannot copy a non-replicated table: " + target + "." + copySource);
                        }
                    }
                }
                executeDDL(clickHouseQuery.toString(), writer);
                if (!synchronous) {
                    DebeziumOffsetManagement.acknowledgeRecords(recordCommitter, cdcRecord, lastRecordInBatch);
                }
                break;
            } catch (Exception e) {
                log.error("Error executing DDL", e);
                if(!retryDDLProperty) {
                    if (synchronous) {
                        throw new ConnectException("ClickHouse DDL failed for " + databaseName, e);
                    }
                    break;
                }
                try {
                    Thread.sleep(SLEEP_TIME);
                } catch (InterruptedException ex) {
                    if (synchronous) {
                        throw ex;
                    }
                    log.error("Error sleeping", ex);
                    Thread.currentThread().interrupt();
                }
                numRetries++;
            }
            if(numRetries >= MAX_DDL_RETRIES) {
                throw new RuntimeException("Max retries exceeded for DDL");
            }
        }
        updateMetrics(DDL);

        // DDL events have a server-level topic (e.g., "SERVER5432"),
        // but data records are cached in topicToDbWriterMap with
        // table-level topics (e.g., "SERVER5432.test.employees").
        // Using sr.topic() directly would remove the wrong key.
        // Construct the data-topic prefix and evict all cached
        // DbWriters for tables in the affected database so they
        // pick up the new schema on next access.
        String dataTopicPrefix = sr.topic() + "." + databaseName + ".";
        topicToDbWriterMap.keySet().removeIf(key -> {
            boolean matched = key.startsWith(dataTopicPrefix);
            if (matched) {
                log.info("Evicting cached DbWriter for topic {}", key);
            }
            return matched;
        });
    }

    private Connection setSystemDbConnection(DBCredentials dbCredentials, ClickHouseSinkConnectorConfig config) {
        String jdbcUrl = BaseDbWriter.getConnectionString(dbCredentials.getHostName(), dbCredentials.getPort(),
                BaseDbWriter.SYSTEM_DB);

        Connection conn = BaseDbWriter.createConnection(jdbcUrl, BaseDbWriter.DATABASE_CLIENT_NAME,
                dbCredentials.getUserName(), dbCredentials.getPassword(), BaseDbWriter.SYSTEM_DB, config);
                writer = new BaseDbWriter(dbCredentials.getHostName(), dbCredentials.getPort(),
                BaseDbWriter.SYSTEM_DB, dbCredentials.getUserName(),
                dbCredentials.getPassword(), config, conn);
        return conn;
    }
    /**
     * Function to get the database name from the SourceRecord.
     * If the database name is not present in the SourceRecord, then
     * the database name is set to "system".
     * Also if a database is overridden in the configuration, then
     * the database name is set to the overridden database name.
     * @param sr
     * @return
     */
    private String getDatabaseName(SourceRecord sr) {
        if (sr != null && sr.key() instanceof Struct) {
            String recordDbName = (String) ((Struct) sr.key()).get("databaseName");
            if (recordDbName != null && !recordDbName.isEmpty()) {

                return recordDbName;
            }
        }
        return "system";
    }

    private void executeDDL(String clickHouseQuery, BaseDbWriter writer) throws SQLException {
        ClickHouseAlterTable cat = new ClickHouseAlterTable();
        DBMetadata dbMetadata = new DBMetadata();
        String[] queries = clickHouseQuery.replaceAll(",$", "").split("\n");
        for (String query : queries) {
            if (!query.isEmpty()) {
                log.info("ClickHouse DDL: " + query);
                dbMetadata.executeDDLQuery(writer.getConnection(), query);
            }
        }
    }

    private void updateMetrics(String DDL) {
        long currentTime = System.currentTimeMillis();
        boolean ddlProcessingResult = true;
        Metrics.updateDdlMetrics(DDL, currentTime, 0, ddlProcessingResult);


        long elapsedTime = System.currentTimeMillis() - currentTime;
        Metrics.updateDdlMetrics(DDL, currentTime, elapsedTime, ddlProcessingResult);
    }

    private void removeEmpty_structs(List<ChangeEvent<SourceRecord, SourceRecord>> list_,List<ChangeEvent<SourceRecord, SourceRecord>> parsed_list) {
        for (ChangeEvent<SourceRecord, SourceRecord> event : list_) {
            SourceRecord sr = event.value();
            Struct struct = (Struct) sr.value();
            if (struct == null || struct.schema() == null || struct.schema().fields() == null) {
                continue;
            }
            parsed_list.add(event);
        }
    }
    /**
     * Function to process every change event record
     * as received from Debezium
     *
     * @param list_ List of ChangeEvent Record
     */
    @VisibleForTesting
    void processChangeRecord(Properties props, List<ChangeEvent<SourceRecord, SourceRecord>> list_,
                                          DebeziumRecordParserService debeziumRecordParserService,
                                          ClickHouseSinkConnectorConfig config,
                                          DebeziumEngine.RecordCommitter<ChangeEvent<SourceRecord, SourceRecord>>
                                                  recordCommitter) throws InterruptedException {
        boolean synchronous = config.getBoolean(ClickHouseSinkConnectorConfigVariables.SINGLE_THREADED.toString());
        // A retry must never reuse records or a committer from a previous engine invocation.
        List<ClickHouseStruct> currentBatch = new ArrayList<>();
        List<ChangeEvent<SourceRecord, SourceRecord>> parsed_list = new ArrayList<>();
        removeEmpty_structs(list_, parsed_list);
        for(int i = 0; i < parsed_list.size(); i++) {
            ChangeEvent<SourceRecord, SourceRecord> event = parsed_list.get(i);
            boolean lastRecordInBatch = i == parsed_list.size() - 1;
            try {
                SourceRecord sr = event.value();
                Struct struct = (Struct) sr.value();

                List<Field> schemaFields = struct.schema().fields();

                Field matchingDDLField = schemaFields.stream()
                        .filter(f -> "DDL".equalsIgnoreCase(f.name()))
                        .findAny()
                        .orElse(null);

                if (matchingDDLField != null) {
                    String ddl = (String) struct.get("ddl");
                    log.debug("Source DB DDL: {} ", ddl);

                    if (ddl != null && !ddl.isEmpty()) {
                        log.info("***** DDL received, Flush all existing records.");
                        appendToRecords(currentBatch, config);
                        currentBatch = new ArrayList<>();
                        int count = 0;
                        // wait queue empty to ensure execute order
                        while (!synchronous && !this.records.isEmpty()) {
                            Thread.sleep(1000);
                            count++;
                            log.debug("Wait Queue empty to execute ddl, sleep time {}", count);
                        }
                        performDDLOperation(ddl, props, sr, config, recordCommitter, event, lastRecordInBatch);
                    }
                } else {
                    ClickHouseStruct chStruct = debeziumRecordParserService.parse(event, recordCommitter, lastRecordInBatch);
                    if (synchronous && chStruct == null && struct.schema().field("op") != null) {
                        throw new ConnectException("Could not parse CDC event for topic " + sr.topic());
                    }
                    if (chStruct != null) {
                        currentBatch.add(chStruct);
                        try {
                            ReplicationStatusSingleton.getInstance().setReplicationLag(chStruct.getReplicationLag());
                            ReplicationStatusSingleton.getInstance().setLastRecordTimestamp(chStruct.getTs_ms());
                            ReplicationStatusSingleton.getInstance().setBinLogFile(chStruct.getFile());
                            ReplicationStatusSingleton.getInstance().setBinLogPosition(String.valueOf(chStruct.getPos()));
                            ReplicationStatusSingleton.getInstance().setGtid(String.valueOf(chStruct.getGtid()));
                        } catch (Exception e) {
                            log.error("Error retrieving status metrics: Exception {}", e.toString());
                        }
                    }
                }

            } catch (InterruptedException e) { // Compliant; the interrupted state is restored
                if (synchronous) {
                    throw e;
                }
                log.warn("Thread Interrupted!", e);
                /* Clean up whatever needs to be handled before interrupting  */
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                if (synchronous) {
                    throw new ConnectException("Failed to process Debezium event for " + event.value().topic(), e);
                }
                log.error("Exception processing record", e);
            }
        }
        appendToRecords(currentBatch, config);
        if (synchronous && !list_.isEmpty()) {
            // Preserve source order even if the writes were grouped by table or split by DDL.
            for (ChangeEvent<SourceRecord, SourceRecord> event : list_) {
                recordCommitter.markProcessed(event);
            }
            recordCommitter.markBatchFinished();
        }
    }

    @VisibleForTesting
    void setWriter(BaseDbWriter writer) {
        this.writer = writer;
    }

    private boolean isSnapshotDDL(SourceRecord sr) {
        boolean snapshotDDL = false;
        if(sr.sourceOffset() != null && sr.sourceOffset().containsKey("snapshot")) {
                snapshotDDL = (Boolean) sr.sourceOffset().get("snapshot");
        }
        return snapshotDDL;
    }
    /***
     * Function that checks if the DDL needs to be ignored.
     * @param props Properties (passed by user)
     * @param sr
     * @return
     */
    private boolean checkIfDDLNeedsToBeIgnored(String DDL, Properties props, SourceRecord sr, AtomicBoolean isDropOrTruncate) {

        String disableDDLProperty = props.getProperty(SinkConnectorLightWeightConfig.DISABLE_DDL);
        if (disableDDLProperty != null && disableDDLProperty.equalsIgnoreCase("true")) {
            log.debug("Ignoring DDL");
            return true;
        }

        boolean isSnapshotDDL = isSnapshotDDL(sr);

        String enableSnapshotDDLProperty = props.getProperty(SinkConnectorLightWeightConfig.ENABLE_SNAPSHOT_DDL);
        boolean enableSnapshotDDLPropertyFlag = false;
        if(enableSnapshotDDLProperty != null && enableSnapshotDDLProperty.equalsIgnoreCase("true" )) {
            enableSnapshotDDLPropertyFlag = true;
        }

        // Also if the DDL matches the regex, then ignore it.
        String ignoreDDLRegexProperty = props.getProperty(SinkConnectorLightWeightConfig.IGNORE_DDL_REGEX);
        // The IGNORE_DDL_REGEX will be a list of regex separated by 2 pipe(##).
        // Example: ^ALTER TABLE .* ADD COLUMN .*##^ALTER TABLE .* DROP COLUMN .*##^ALTER TABLE .* MODIFY COLUMN .*
        // Separate the list.

        if(ignoreDDLRegexProperty != null && !ignoreDDLRegexProperty.isEmpty()) {
            String[] separatedIgnoreDDLRegexList = ignoreDDLRegexProperty.split("\\|\\|");

            for (String regex : separatedIgnoreDDLRegexList) {
                Pattern p = Pattern.compile(regex);
                Matcher m = p.matcher(DDL);
                if (m.find()) {
                    lastIgnoredDDL = DDL;
                    log.info("Ignoring DDL: " + DDL + " as it matches the regex: " + regex);
                    return true;
                }
            }
        }

        String disableDropAndTruncateProperty = props.getProperty(SinkConnectorLightWeightConfig.DISABLE_DROP_TRUNCATE);
        if(disableDropAndTruncateProperty != null && disableDropAndTruncateProperty.equalsIgnoreCase("true") && isDropOrTruncate.get()== true) {
            log.debug("Ignoring Drop or Truncate");
            return true;
        }
        if(isSnapshotDDL== true && enableSnapshotDDLPropertyFlag == false) {
            // User wants to ignore snapshot
            return true;
        } else {
            return false;
        }
    }

    /**
     * Function to setup separate processing thread/thread pool.
     *
     * @param config
     */
    private void setupProcessingThread(ClickHouseSinkConnectorConfig config) {


        if(config.getBoolean(ClickHouseSinkConnectorConfigVariables.SINGLE_THREADED.toString())) {
            log.info("********* Running in Single Threaded mode *********");
            singleThreadedWriter = new ClickHouseBatchWriter(config, new HashMap(), topicToDbWriterMap);
        }
        else {
            ThreadFactory namedThreadFactory =
                    new ThreadFactoryBuilder().setNameFormat("Sink Connector thread-pool-%d").build();
            this.executor = new ClickHouseBatchExecutor(config.getInt(ClickHouseSinkConnectorConfigVariables.THREAD_POOL_SIZE.toString()), namedThreadFactory);
            for (int i = 0; i < config.getInt(ClickHouseSinkConnectorConfigVariables.THREAD_POOL_SIZE.toString()); i++) {
                this.executor.scheduleAtFixedRate(new ClickHouseBatchRunnable(this.records, config, new HashMap(), topicToDbWriterMap), 0,
                        config.getLong(ClickHouseSinkConnectorConfigVariables.BUFFER_FLUSH_TIME.toString()), TimeUnit.MILLISECONDS);
            }
        }
    }

    private void appendToRecords(List<ClickHouseStruct> convertedRecords, ClickHouseSinkConnectorConfig config) throws InterruptedException {
        if (convertedRecords.isEmpty()) {
            return;
        }
        addVersion(convertedRecords);
        // If config is set to single threaded.
        if(config.getBoolean(ClickHouseSinkConnectorConfigVariables.SINGLE_THREADED.toString())) {
            singleThreadedWriter.persistRecords(convertedRecords);

        } else {
            synchronized (this.records) {
                this.records.add(convertedRecords);
            }
        }


    }

    /**
     * 同一 ts_ms(源库事件时间)内的记录序号, 从 0 开始, ts_ms 变化即归零.
     *
     * 低位只需要"同一毫秒内严格递增"这一个性质, 跨毫秒的先后由版本号高位的 ts_ms 保证,
     * 因此不再把序号 pad 成 (debezium_ts_ms * 1e6 + N) 的大数 —— 那样只有低 22 位有效,
     * 残数每 2^21 行就会回绕.
     *
     * 用静态字段维持跨批次连续性: 同一毫秒的记录即使落在不同批次, 序号也不会重复
     * (否则同毫秒、同主键的两条变更会拿到相同版本号, 合并结果不确定).
     */
    public static long sequenceNumber = 0;
    private static long lastSequenceTsMs = Long.MIN_VALUE;

    /**
     * Function to add version to every record.
     * @param chStructs
     */
    public static void addVersion(List<ClickHouseStruct> chStructs) {

        if(chStructs.isEmpty()) {
            return;
        }
        for(ClickHouseStruct chStruct: chStructs) {
            if(chStruct.getTs_ms() != lastSequenceTsMs) {
                lastSequenceTsMs = chStruct.getTs_ms();
                sequenceNumber = 0;
            } else {
                sequenceNumber++;
            }
            chStruct.setSequenceNumber(sequenceNumber);
        }
    }
}
