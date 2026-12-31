package com.altinity.clickhouse.debezium.embedded;

import com.altinity.clickhouse.debezium.embedded.api.DebeziumEmbeddedRestApi;
import com.altinity.clickhouse.debezium.embedded.cdc.DebeziumChangeEventCapture;
import com.altinity.clickhouse.debezium.embedded.cdc.DebeziumJdbcStorageOperations;
import com.altinity.clickhouse.debezium.embedded.cdc.ReplicationStatusSingleton;
import com.altinity.clickhouse.debezium.embedded.common.PropertiesHelper;
import com.altinity.clickhouse.debezium.embedded.config.ConfigLoader;
import com.altinity.clickhouse.debezium.embedded.config.ConfigurationService;
import com.altinity.clickhouse.debezium.embedded.parser.DebeziumRecordParserService;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfigVariables;
import com.altinity.clickhouse.sink.connector.db.HikariDbSource;
import com.google.inject.Guice;
import com.google.inject.Injector;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.jul.Log4jBridgeHandler;

import java.io.IOException;
import java.sql.Connection;
import java.util.Properties;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

public class ClickHouseDebeziumEmbeddedApplication {

    private static final Logger log = LogManager.getLogger(ClickHouseDebeziumEmbeddedApplication.class);

    private static ClickHouseDebeziumEmbeddedApplication embeddedApplication;

    private static volatile DebeziumChangeEventCapture debeziumChangeEventCapture;

    // Guarded by the application lock. An automatic retry must respect a manual stop.
    private static boolean replicationRequested;
    private static final Properties userProperties = new Properties();

    private static Injector injector;

    private static Properties props;

    private static Timer monitoringTimer;

    private static TimerTask monitoringTimerTask;

    // store the configuration file
    // so that it can be refreshed on restart.
    private static String configurationFile;
    /**
     * Main Entry for the application
     * @param args arguments
     * @throws Exception Exception
     */

    public static void main(String[] args) throws Exception {


        Log4jBridgeHandler.install(false, "", true);
        System.setProperty("java.util.logging.manager", "org.apache.logging.log4j.jul.LogManager");

        System.setProperty("log4j.configurationFile", "resources/log4j2.xml");

        embeddedApplication = new ClickHouseDebeziumEmbeddedApplication();
        String loggingLevel = System.getenv("LOGGING_LEVEL");
        if(loggingLevel != null) {
            // If the user passes a wrong level, it defaults to DEBUGl
            LogManager.getRootLogger().atLevel(Level.toLevel(loggingLevel));
        } else {
            LogManager.getRootLogger().atLevel(Level.INFO);
        }
        injector = Guice.createInjector(new AppInjector());

        printDockerInfo();
        props = new Properties();
        if(args.length > 0) {
            log.info(String.format("****** CONFIGURATION FILE: %s ********", args[0]));

            try {
                configurationFile = args[0];
                props = loadPropertiesFile(configurationFile);
            } catch(Exception e) {
                log.error("Error parsing configuration file, USAGE: java -jar <jar_file> <yaml_config_file>: \n" + e.toString());
                System.exit(-1);
            }
        } else {
            props = injector.getInstance(ConfigurationService.class).parse();
        }

        setupMonitoringThread(new ClickHouseSinkConnectorConfig(PropertiesHelper.toMap(props)), props);

        embeddedApplication.start(injector.getInstance(DebeziumRecordParserService.class), props, false);

        try {
            DebeziumEmbeddedRestApi.startRestApi(props, injector, debeziumChangeEventCapture, userProperties);
        } catch(Exception e) {
            log.error("Error starting REST API server", e);
        }
    }

    private static void printDockerInfo() {
        try {

            String dockerTag = System.getenv("DOCKER_TAG");
            // log the docker tag if it is set
            if(dockerTag != null) {
                //Extract the string after :
                // altinityinfra/clickhouse-sink-connector:${{ env.IMAGE_TAG }}-lt
                //String version = dockerTag.substring(dockerTag.indexOf(":") + 1);
                log.info("***** Sink Connector Release version: *********** " + dockerTag);
            }
        } catch(Exception e) {
            log.error("Error printing docker info", e);
        }
    }

    /**
     * Function to load properties from user provided file path
     * @param filePath user provided file path
     * @throws Exception
     */
    private static Properties loadPropertiesFile(String filePath) throws Exception {
        Properties settings = PropertiesHelper.getProperties("config.properties");
        settings.putAll(new ConfigLoader().loadFromFile(filePath));
        return settings;
    }

    /** Complete only after synchronous startup checks, including storage validation, have succeeded. */
    public static CompletableFuture<String> startDebeziumEventLoop(Injector injector, Properties props) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                synchronized (ClickHouseDebeziumEmbeddedApplication.class) {
                    stop();
                    start(injector.getInstance(DebeziumRecordParserService.class), props, true);
                }
                return "Replication startup accepted";
            } catch (Exception failure) {
                throw new CompletionException(failure);
            }
        });
    }

    public static synchronized void start(DebeziumRecordParserService recordParserService,
                                          Properties props, boolean forceStart) throws Exception {
        Properties settings = forceStart && configurationFile != null
                ? loadPropertiesFile(configurationFile) : (Properties) props.clone();
        if (forceStart) {
            settings.putAll(userProperties);
        }
        var capture = new DebeziumChangeEventCapture();
        try {
            capture.setup(settings, recordParserService, forceStart);
        } catch (Exception failure) {
            HikariDbSource.close();
            throw failure;
        }
        synchronized (props) {
            props.clear();
            props.putAll(settings);
        }
        debeziumChangeEventCapture = capture;
        replicationRequested = capture.hasEngine();
    }

    public static synchronized boolean isReplicationRequested() {
        return replicationRequested;
    }

    public static synchronized void stop() throws IOException {
        stopCapture();
        replicationRequested = false;
    }

    private static void stopCapture() throws IOException {
        if (debeziumChangeEventCapture != null) {
            debeziumChangeEventCapture.stop();
            debeziumChangeEventCapture = null;
            // Pools are indexed by database name. A reload can change the endpoint or credentials.
            HikariDbSource.close();
            ReplicationStatusSingleton.getInstance().setLastRecordTimestamp(-1);
        }
    }

    static synchronized void checkEventLoop(Properties settings, long timeoutSeconds) throws Exception {
        if (!replicationRequested) {
            return;
        }
        if (debeziumChangeEventCapture != null) {
            long lastRecord = ReplicationStatusSingleton.getInstance().getLastRecordTimestamp();
            if (lastRecord == -1) {
                try (Connection conn = DebeziumJdbcStorageOperations.openOffsetConnection(settings)) {
                    lastRecord = new DebeziumJdbcStorageOperations().getLatestRecordTimestamp(conn, settings);
                }
            }
            if (lastRecord == -1 || (System.currentTimeMillis() - lastRecord) / 1000 < timeoutSeconds) {
                return;
            }
            log.info("No records within {} seconds, restarting replication", timeoutSeconds);
            stopCapture();
        }
        // Keep the request set if validation fails, so the next interval retries startup.
        start(injector.getInstance(DebeziumRecordParserService.class), settings, true);
    }

    /**
     * Function to setup monitoring thread.
     * @param config
     */
    private static void setupMonitoringThread(ClickHouseSinkConnectorConfig config, Properties props) {

        try {
            // Stop the timer, if its already running.
            boolean restartEventLoop = config.getBoolean(String.valueOf(ClickHouseSinkConnectorConfigVariables.RESTART_EVENT_LOOP));

            if (!restartEventLoop) {
                return;
            }

            long restartEventLoopTimeout = config.getLong(String.valueOf(ClickHouseSinkConnectorConfigVariables.RESTART_EVENT_LOOP_TIMEOUT_PERIOD));

            monitoringTimerTask = new TimerTask() {
                @Override
                public void run() {
                    Thread.currentThread().setName("Sink connector Monitoring thread");
                    try {
                        checkEventLoop(props, restartEventLoopTimeout);
                    } catch (Exception e) {
                        // Throwing from a TimerTask permanently stops the monitoring thread.
                        log.error("Failed to check replication status, retrying on the next interval", e);
                    }

                }
            };
            //running timer task as daemon thread
            monitoringTimer = new Timer(true);
            monitoringTimer.scheduleAtFixedRate(monitoringTimerTask, 0, restartEventLoopTimeout * 1000);

        } catch (Exception e) {
            log.error("Error setting up monitoring thread", e);
        }

    }

    public DebeziumChangeEventCapture getDebeziumEventCapture() {
        return debeziumChangeEventCapture;
    }
}
