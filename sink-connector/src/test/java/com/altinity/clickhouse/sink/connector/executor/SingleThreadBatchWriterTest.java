package com.altinity.clickhouse.sink.connector.executor;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class SingleThreadBatchWriterTest {
    private ClickHouseStruct event(String topic) {
        return new ClickHouseStruct(0, topic, null, 0, 1L, null, null, null,
                ClickHouseConverter.CDC_OPERATION.CREATE);
    }

    @Test
    void stopsAtFirstUnwrittenTopic() {
        List<String> writes = new ArrayList<>();
        ClickHouseBatchWriter writer = new ClickHouseBatchWriter(new ClickHouseSinkConnectorConfig(Map.of()), null, null) {
            @Override
            boolean processRecordsByTopic(String topic, List<ClickHouseStruct> records) {
                writes.add(topic);
                return !topic.equals("failed");
            }
        };
        assertThrows(ConnectException.class, () ->
                writer.persistRecords(List.of(event("first"), event("failed"), event("last"))));
        assertEquals(List.of("first", "failed"), writes);
    }

    @Test
    void preservesJdbcErrorAndPropagatesInterrupts() {
        ClickHouseBatchWriter writer = new ClickHouseBatchWriter(new ClickHouseSinkConnectorConfig(Map.of()), null, null) {
            @Override
            boolean processRecordsByTopic(String topic, List<ClickHouseStruct> records) throws Exception {
                if (topic.equals("cancel")) {
                    throw new InterruptedException();
                }
                throw new SQLException("write failed");
            }
        };
        ConnectException failure = assertThrows(ConnectException.class, () -> writer.persistRecords(List.of(event("db"))));
        assertInstanceOf(SQLException.class, failure.getCause());
        assertThrows(InterruptedException.class, () -> writer.persistRecords(List.of(event("cancel"))));
    }
}
