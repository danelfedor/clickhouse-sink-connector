package com.altinity.clickhouse.sink.connector.executor;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;

import static org.junit.jupiter.api.Assertions.*;

class KafkaOffsetPreflightTest {
    @Test
    void bothWritersCheckOffsetsBeforeTouchingBusinessTables() {
        var config = new ClickHouseSinkConnectorConfig(Map.of(
                "enable.kafka.offset", "true", "auto.create.tables.replicated", "true"));
        var event = new ClickHouseStruct(0, "orders", null, 0, 1L, null, null, null,
                ClickHouseConverter.CDC_OPERATION.CREATE);
        event.setDatabase("sales");
        SQLException unavailable = new SQLException("Cannot check Kafka offset table");
        Connection connection = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                    if (method.getName().equals("isClosed")) {
                        return false;
                    }
                    if (method.getName().equals("prepareStatement")) {
                        assertEquals("SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = ?", args[0]);
                        throw unavailable;
                    }
                    throw new AssertionError("Unexpected business operation: " + method.getName());
                });
        var synchronous = new ClickHouseBatchWriter(config, null, null) {
            @Override
            Connection getClickHouseConnection(String databaseName) {
                return connection;
            }
        };
        var queued = new ClickHouseBatchRunnable(new LinkedBlockingQueue<>(), config, null, null) {
            @Override
            Connection getClickHouseConnection(String databaseName) {
                return connection;
            }
        };
        assertSame(unavailable, assertThrows(IllegalStateException.class,
                () -> synchronous.processRecordsByTopic("orders", List.of(event))).getCause());
        assertSame(unavailable, assertThrows(IllegalStateException.class,
                () -> queued.processRecordsByTopic("orders", List.of(event))).getCause());
    }
}
