package com.altinity.clickhouse.sink.connector.db.batch;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter.CDC_OPERATION;
import com.altinity.clickhouse.sink.connector.db.DBMetadata;
import com.altinity.clickhouse.sink.connector.model.BlockMetaData;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class PreparedStatementExecutorTest {
    private final ClickHouseSinkConnectorConfig config = new ClickHouseSinkConnectorConfig(Map.of("buffer.max.records", "1"));
    private final PreparedStatementExecutor executor = new PreparedStatementExecutor("is_deleted", null,
            "_version", "target", ZoneOffset.UTC);
    private final List<String> statements = new ArrayList<>();
    private final AtomicInteger executions = new AtomicInteger();

    private ClickHouseStruct record(long offset, CDC_OPERATION operation) {
        Struct after = new Struct(SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build()).put("id", 1);
        ClickHouseStruct record = new ClickHouseStruct(offset, "items", null, 0, 1700000000000L,
                null, operation == CDC_OPERATION.TRUNCATE ? null : after, null, operation);
        record.setTs_ms(1700000000000L);
        record.setDatabase("source");
        return record;
    }

    @Test
    void explicitNullIsNotReplacedBySchemaDefault() throws Exception {
        Schema optional = SchemaBuilder.int32().optional().defaultValue(7).build();
        Struct row = new Struct(SchemaBuilder.struct().field("count", optional).build()).put("count", null);
        List<String> calls = new ArrayList<>();
        PreparedStatement ps = (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, (proxy, method, args) -> {
                    calls.add(method.getName());
                    return null;
                });
        executor.insertPreparedStatement(Map.of("count", 1), ps, row.schema().fields(),
                record(1, CDC_OPERATION.CREATE), row, false, config, Map.of("count", "Nullable(Int32)"),
                DBMetadata.TABLE_ENGINE.MERGE_TREE, "items");
        assertEquals(List.of("setNull"), calls);
    }

    @Test
    void versionsOrderBeforeAfterAndKafkaOffsets() {
        ClickHouseStruct event = record(22, CDC_OPERATION.UPDATE);
        long before = PreparedStatementExecutor.calculateVersionId(event, true, config);
        long after = PreparedStatementExecutor.calculateVersionId(event, false, config);
        assertEquals(before + 1, after);
        assertTrue(after < PreparedStatementExecutor.calculateVersionId(record(23, CDC_OPERATION.DELETE), true, config));
        event.setSequenceNumber(0);
        long embedded = PreparedStatementExecutor.calculateVersionId(event, true, config);
        assertEquals(1700000000000L, (embedded >>> 22) + 1288834974657L);
        assertEquals(0, embedded & ((1L << 22) - 1));
    }

    private Connection connection(int... results) {
        PreparedStatement ps = (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "executeBatch":
                            int result = results[executions.getAndIncrement()];
                            if (result == 0) throw new SQLException("simulated failure");
                            return new int[]{result};
                        case "execute": return true;
                        default: return null;
                    }
                });
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if ("isClosed".equals(method.getName())) return false;
                    if ("prepareStatement".equals(method.getName())) {
                        statements.add((String) args[0]);
                        return ps;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private boolean write(Connection conn, ClickHouseStruct... events) throws Exception {
        Map<MutablePair<String, Map<String, Integer>>, List<ClickHouseStruct>> queries = new LinkedHashMap<>();
        Map<String, String> types = Map.of("id", "Int32");
        assertTrue(new GroupInsertQueryWithBatchRecords().groupQueryWithRecords(List.of(events), queries,
                new HashMap<>(), config, "items", "target", conn, types));
        return executor.addToPreparedStatementBatch("items", queries, new BlockMetaData(), config, conn,
                "items", types, DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE);
    }

    @Test
    void successfulFirstBatchCannotMaskFailedRetry() throws Exception {
        assertFalse(write(connection(1, Statement.EXECUTE_FAILED, 0),
                record(1, CDC_OPERATION.CREATE), record(2, CDC_OPERATION.CREATE)));
        assertEquals(3, executions.get());
    }

    @Test
    void truncateUsesDestinationThenRetriesFollowingInsert() throws Exception {
        assertTrue(write(connection(0, Statement.SUCCESS_NO_INFO), record(1, CDC_OPERATION.CREATE),
                record(2, CDC_OPERATION.TRUNCATE), record(3, CDC_OPERATION.CREATE)));
        assertEquals("TRUNCATE TABLE target.items", statements.get(0));
        assertEquals(2, executions.get());
    }
}
