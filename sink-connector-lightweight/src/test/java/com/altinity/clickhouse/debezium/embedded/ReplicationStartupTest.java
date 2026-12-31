package com.altinity.clickhouse.debezium.embedded;

import com.altinity.clickhouse.debezium.embedded.cdc.ReplicationStatusSingleton;
import com.altinity.clickhouse.debezium.embedded.parser.DebeziumRecordParserService;
import com.google.inject.Guice;
import org.junit.jupiter.api.Test;

import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationStartupTest {
    @Test
    void monitoringRespectsSkippedStartupAndManualStop() throws Exception {
        Properties settings = new Properties();
        settings.setProperty("metrics.enable", "false");
        settings.setProperty("skip_replica_start", "true");
        var parser = Guice.createInjector(new AppInjector()).getInstance(DebeziumRecordParserService.class);
        ClickHouseDebeziumEmbeddedApplication.start(parser, settings, false);
        try {
            ReplicationStatusSingleton.getInstance().setLastRecordTimestamp(1);
            ClickHouseDebeziumEmbeddedApplication.checkEventLoop(settings, 1);
            assertFalse(ClickHouseDebeziumEmbeddedApplication.isReplicationRequested());
        } finally {
            ClickHouseDebeziumEmbeddedApplication.stop();
        }
        ClickHouseDebeziumEmbeddedApplication.checkEventLoop(settings, 1);
        assertFalse(ClickHouseDebeziumEmbeddedApplication.isReplicationRequested());
        assertEquals(-1, ReplicationStatusSingleton.getInstance().getLastRecordTimestamp());
    }

    @Test
    void startupReportsValidationFailureWithoutReloadingANullFile() {
        Properties settings = new Properties();
        settings.setProperty("metrics.enable", "false");
        settings.setProperty("offset.storage.jdbc.url", "jdbc:clickhouse://localhost:8123/meta");
        settings.setProperty("offset.storage.jdbc.offset.table.ddl", "CREATE TABLE %s (id String) ENGINE=Memory");
        var future = ClickHouseDebeziumEmbeddedApplication.startDebeziumEventLoop(Guice.createInjector(new AppInjector()), settings);
        var failure = assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        assertTrue(failure.getCause().getMessage().contains("Memory"));
        assertEquals(3, settings.size());
    }
}
