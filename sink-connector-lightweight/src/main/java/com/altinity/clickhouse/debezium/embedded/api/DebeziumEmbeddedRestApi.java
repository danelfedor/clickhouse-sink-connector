package com.altinity.clickhouse.debezium.embedded.api;

import com.altinity.clickhouse.debezium.embedded.ClickHouseDebeziumEmbeddedApplication;
import com.altinity.clickhouse.debezium.embedded.cdc.DebeziumChangeEventCapture;
import com.altinity.clickhouse.debezium.embedded.cdc.DebeziumJdbcStorageOperations;
import com.altinity.clickhouse.debezium.embedded.cdc.ReplicationStatusSingleton;
import com.altinity.clickhouse.debezium.embedded.common.PropertiesHelper;
import com.altinity.clickhouse.debezium.embedded.config.SinkConnectorLightWeightConfig;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.google.inject.Injector;
import io.javalin.Javalin;
import io.javalin.http.Handler;
import io.javalin.http.HttpStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.simple.JSONObject;
import org.json.simple.parser.JSONParser;

import java.sql.Connection;
import java.util.Properties;

import static com.altinity.clickhouse.debezium.embedded.cdc.DebeziumOffsetStorage.*;

public class DebeziumEmbeddedRestApi {

    private static final Logger log = LogManager.getLogger(DebeziumEmbeddedRestApi.class);

    static Javalin app;
    public static void startRestApi(Properties props, Injector injector,
                             DebeziumChangeEventCapture debeziumChangeEventCapture,
                             Properties userProperties) {
        String cliPort = props.getProperty(SinkConnectorLightWeightConfig.CLI_PORT);
        if(cliPort == null || cliPort.isEmpty()) {
            cliPort = "7000";
        }

        app = createRestApi(props, injector, userProperties).start(Integer.parseInt(cliPort));
    }

    static Javalin createRestApi(Properties props, Injector injector, Properties userProperties) {
        Javalin app = Javalin.create();
        app.get("/", ctx -> ctx.result("Hello World"));
        app.get("/stop", ctx -> ClickHouseDebeziumEmbeddedApplication.stop());
        app.get("/status", ctx -> {
            Properties snapshot = (Properties) props.clone();
            ClickHouseSinkConnectorConfig config = new ClickHouseSinkConnectorConfig(PropertiesHelper.toMap(snapshot));
            try (Connection connection = DebeziumJdbcStorageOperations.openOffsetConnection(snapshot)) {
                ctx.result(new DebeziumJdbcStorageOperations().getDebeziumStorageStatus(connection, config, snapshot));
            } catch (Exception e) {
                log.error("Client - Error getting status", e);
                JSONObject error = new JSONObject();
                error.put("error", "Cannot read replication status");
                ctx.status(HttpStatus.INTERNAL_SERVER_ERROR).result(error.toJSONString());
            }
        });

        app.delete("/offsets", whileStopped(ctx -> {
            try (Connection connection = DebeziumJdbcStorageOperations.openOffsetConnection(props)) {
                new DebeziumJdbcStorageOperations().deleteOffsets(connection, props);
            }
        }));

        app.post("/binlog", whileStopped(ctx -> {
            String body = ctx.body();
            JSONObject jsonObject = (JSONObject) new JSONParser().parse(body);
            String binlogFile = (String) jsonObject.get(BINLOG_FILE);
            String binlogPosition = (String) jsonObject.get(BINLOG_POS);
            String gtid = (String) jsonObject.get(GTID);

            String sourceHost = (String) jsonObject.get(SOURCE_HOST);
            String sourcePort = (String) jsonObject.get(SOURCE_PORT);
            String sourceUser = (String) jsonObject.get(SOURCE_USER);
            String sourcePassword = (String) jsonObject.get(SOURCE_PASSWORD);

            ClickHouseSinkConnectorConfig config = new ClickHouseSinkConnectorConfig(PropertiesHelper.toMap(props));

            Properties changes = new Properties();
            if(sourceHost != null && !sourceHost.isEmpty()) {
                changes.setProperty("database.hostname", sourceHost);
            }

            if(sourcePort != null && !sourcePort.isEmpty()) {
                changes.setProperty("database.port", sourcePort);
            }

            if(sourceUser != null && !sourceUser.isEmpty()) {
                changes.setProperty("database.user", sourceUser);
            }

            if(sourcePassword != null && !sourcePassword.isEmpty()) {
                changes.setProperty("database.password", sourcePassword);
            }

            DebeziumJdbcStorageOperations debeziumJdbcStorageOperations = new DebeziumJdbcStorageOperations();
            try (Connection connection = DebeziumJdbcStorageOperations.openOffsetConnection(props)) {
                debeziumJdbcStorageOperations.updateDebeziumStorageStatus(connection, config, props,
                        binlogFile, binlogPosition, gtid);
            }
            userProperties.putAll(changes);
            log.info("Processed binlog update request");
        }));

        app.delete("/schema-history", whileStopped(ctx -> {
            ClickHouseSinkConnectorConfig config = new ClickHouseSinkConnectorConfig(PropertiesHelper.toMap(props));
            try (Connection connection = DebeziumJdbcStorageOperations.openHistoryConnection(props)) {
                new DebeziumJdbcStorageOperations().deleteSchemaHistory(connection, config, props);
            }
        }));

        app.post("/lsn", whileStopped(ctx -> {
            String body = ctx.body();
            JSONObject jsonObject = (JSONObject) new JSONParser().parse(body);
            String lsn = (String) jsonObject.get(LSN);

            ClickHouseSinkConnectorConfig config = new ClickHouseSinkConnectorConfig(PropertiesHelper.toMap(props));

            DebeziumJdbcStorageOperations debeziumJdbcStorageOperations = new DebeziumJdbcStorageOperations();
            try (Connection connection = DebeziumJdbcStorageOperations.openOffsetConnection(props)) {
                debeziumJdbcStorageOperations.updateDebeziumStorageStatus(connection, config, props, lsn);
            }
            log.info("Processed LSN update request");
        }));

        Handler restart = ctx -> ctx.future(() -> ClickHouseDebeziumEmbeddedApplication
                .startDebeziumEventLoop(injector, props)
                .thenAccept(ctx::result)
                .exceptionally(failure -> {
                    log.error("Failed to start replication", failure);
                    ctx.status(HttpStatus.INTERNAL_SERVER_ERROR).result("Failed to start replication");
                    return null;
                }));
        app.get("/start", restart);
        app.get("/restart", restart);
        return app;
    }

    private static Handler whileStopped(Handler action) {
        return ctx -> {
            // Serialize checkpoint changes with start and stop, including asynchronous engine startup.
            synchronized (ClickHouseDebeziumEmbeddedApplication.class) {
                if (ClickHouseDebeziumEmbeddedApplication.isReplicationRequested()
                        || ReplicationStatusSingleton.getInstance().isReplicationRunning()) {
                    ctx.status(HttpStatus.BAD_REQUEST).result("Stop replication before changing storage");
                    return;
                }
                try {
                    action.handle(ctx);
                } catch (Exception e) {
                    log.error("Storage operation failed", e);
                    ctx.status(HttpStatus.INTERNAL_SERVER_ERROR).result("Storage operation failed");
                }
            }
        };
    }

    // Stop the javalin server
    public static void stop() {
        if(app != null)
            app.stop();
    }

    // Return the app instance.
    public static Javalin app() {
        return app;
    }
}
