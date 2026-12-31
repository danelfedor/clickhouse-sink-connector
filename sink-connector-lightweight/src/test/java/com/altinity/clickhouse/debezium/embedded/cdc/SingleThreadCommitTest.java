package com.altinity.clickhouse.debezium.embedded.cdc;

import com.altinity.clickhouse.debezium.embedded.parser.DebeziumRecordParserService;
import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter;
import com.altinity.clickhouse.sink.connector.executor.ClickHouseBatchWriter;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class SingleThreadCommitTest {
    private final ClickHouseSinkConnectorConfig config = new ClickHouseSinkConnectorConfig(Map.of("single.threaded", "true"));
    private final DebeziumChangeEventCapture capture = new DebeziumChangeEventCapture();
    private final List<String> calls = new ArrayList<>();
    private final DebeziumRecordParserService parser = (event, committer, last) ->
            new ClickHouseStruct(0, event.destination(), null, 0, 1L, null, null, null,
                    ClickHouseConverter.CDC_OPERATION.CREATE, event, committer, last);

    private record Event(SourceRecord value) implements ChangeEvent<SourceRecord, SourceRecord> {
        public SourceRecord key() { return null; }
        public Integer partition() { return 0; }
        public String destination() { return value.topic(); }
    }

    private static Event event(String topic, String field) {
        Schema schema = SchemaBuilder.struct().field(field, Schema.STRING_SCHEMA).build();
        Struct value = new Struct(schema).put(field, field.equals("ddl") ? "CREATE DATABASE sample" : "c");
        return new Event(new SourceRecord(Map.of(), Map.of(), topic, schema, value));
    }

    private class Committer implements DebeziumEngine.RecordCommitter<ChangeEvent<SourceRecord, SourceRecord>> {
        public void markProcessed(ChangeEvent<SourceRecord, SourceRecord> event) throws InterruptedException {
            calls.add("ack " + event.destination());
        }

        public void markBatchFinished() { calls.add("finish"); }
        public void markProcessed(ChangeEvent<SourceRecord, SourceRecord> event, DebeziumEngine.Offsets offsets) {
            fail("Unexpected offset override");
        }
        public DebeziumEngine.Offsets buildOffsets() { throw new UnsupportedOperationException(); }
    }

    SingleThreadCommitTest() {
        capture.singleThreadedWriter = new ClickHouseBatchWriter(config, null, null) {
            @Override
            public void persistRecords(List<ClickHouseStruct> records) {
                for (ClickHouseStruct record : records) {
                    calls.add("write " + record.getTopic());
                    if (record.getTopic().equals("failed")) {
                        throw new ConnectException("failed");
                    }
                }
            }
        };
    }

    @Test
    void signalsCloseBeforeWaitingForEngineThread() throws Exception {
        var closed = new java.util.concurrent.CountDownLatch(1);
        capture.engine = new DebeziumEngine<>() {
            public void run() {
                try {
                    closed.await();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
            public void close() { closed.countDown(); }
        };
        capture.singleThreadDebeziumEventExecutor.submit(capture.engine);
        assertTimeoutPreemptively(java.time.Duration.ofSeconds(3), capture::stop);
        assertTrue(capture.singleThreadDebeziumEventExecutor.isTerminated());
    }

    @Test
    void failedFlushBeforeDdlDoesNotAdvanceOffsetsOrLeakRecordsToRetry() throws Exception {
        assertThrows(ConnectException.class, () -> capture.processChangeRecord(new Properties(),
                List.of(event("failed", "op"), event("schema", "ddl"), event("later", "op")), parser, config, new Committer()));
        assertEquals(List.of("write failed"), calls);
        calls.clear();
        capture.processChangeRecord(new Properties(), List.of(event("retry", "op")), parser, config, new Committer());
        assertEquals(List.of("write retry", "ack retry", "finish"), calls);
    }

    @Test
    void commitsOnceOnlyAfterAllWritesSucceed() throws Exception {
        Properties props = new Properties();
        props.setProperty("disable.ddl", "true");
        capture.processChangeRecord(props, List.of(event("first", "op"), event("schema", "ddl"),
                event("last", "op")), parser, config, new Committer());
        assertEquals(List.of("write first", "write last", "ack first", "ack schema", "ack last", "finish"), calls);
    }

    @Test
    void parseFailureCannotBeSkippedByLaterRecords() {
        assertThrows(ConnectException.class, () -> capture.processChangeRecord(new Properties(),
                List.of(event("unparsed", "op"), event("later", "op")), (e, c, last) -> null, config, new Committer()));
        assertTrue(calls.isEmpty());
    }

    @Test
    void interruptedAcknowledgementNeverFinishesBatch() {
        Committer committer = new Committer() {
            @Override
            public void markProcessed(ChangeEvent<SourceRecord, SourceRecord> event) throws InterruptedException {
                throw new InterruptedException();
            }
        };
        assertThrows(InterruptedException.class, () -> capture.processChangeRecord(new Properties(),
                List.of(event("first", "op")), parser, config, committer));
        assertEquals(List.of("write first"), calls);
    }
}
