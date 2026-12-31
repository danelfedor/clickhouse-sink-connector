package com.altinity.clickhouse.sink.connector.model;

import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.Assert;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

public class ClickHouseStructTest {

    ClickHouseStruct st;

    @Test
    public void readsThreadAndReplicationMetadataFromSource() {
        Struct source = new Struct(SchemaBuilder.struct().field("thread", Schema.INT32_SCHEMA)
                .field("gtid", Schema.STRING_SCHEMA).field("db", Schema.STRING_SCHEMA).build())
                .put("thread", 42).put("gtid", "uuid:123").put("db", "sales");
        ClickHouseStruct record = new ClickHouseStruct(1, "topic", null, 0, 123L, null, null,
                Map.of("source", source), ClickHouseConverter.CDC_OPERATION.CREATE);
        Assert.assertEquals(42, record.getThread());
        Assert.assertEquals(123, record.getGtid());
        Assert.assertEquals("sales", record.getDatabase());
        source.put("gtid", "uuid:bad");
        record = new ClickHouseStruct(1, "topic", null, 0, 123L, null, null,
                Map.of("source", source), ClickHouseConverter.CDC_OPERATION.CREATE);
        Assert.assertEquals(-1, record.getGtid());
        Assert.assertEquals("sales", record.getDatabase());
    }

    @Test
    public void testGtid() {

        Map<String, Object> metaData = new HashMap<String, Object>();

        metaData.put("source", new Struct(SchemaBuilder.struct().field("gtid", Schema.STRING_SCHEMA).build()).put("gtid", "0010-122323-0232323:2179558590"));

        String keyField = "customer";
        Schema basicKeySchema = SchemaBuilder
                .struct()
                .field(keyField, Schema.STRING_SCHEMA)
                .build();

        st = new ClickHouseStruct(10, "topic_1", new Struct(basicKeySchema), 100,
                12322323L, new Struct(basicKeySchema), new Struct(basicKeySchema),
                metaData, ClickHouseConverter.CDC_OPERATION.CREATE);

        Assert.assertTrue(st.getGtid() == 2179558590L);

    }
}
