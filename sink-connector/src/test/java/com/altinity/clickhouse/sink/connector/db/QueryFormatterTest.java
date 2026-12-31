package com.altinity.clickhouse.sink.connector.db;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class QueryFormatterTest {
    private final Map<String, String> columns = new LinkedHashMap<>();
    private final List<Field> fields = List.of(new Field("customerName", 0, Schema.STRING_SCHEMA),
            new Field("quantity", 1, Schema.INT32_SCHEMA));

    QueryFormatterTest() {
        columns.put("customerName", "String");
        columns.put("_topic", "String");
        columns.put("quantity", "UInt32");
    }

    private void checkInsert(boolean metadata, boolean raw, String rawColumn, String sql, Map<String, Integer> indices) {
        var result = new QueryFormatter().getInsertQueryUsingInputFunction("products", fields, columns,
                metadata, raw, rawColumn, "employees");
        assertEquals(sql, result.left.trim());
        assertEquals(indices, result.right);
    }

    @Test
    void includesKafkaMetadata() {
        checkInsert(true, false, null, "insert into `products`(`customerName`,`_topic`,`quantity`) values(?,?,?)",
                Map.of("customerName", 1, "_topic", 2, "quantity", 3));
    }

    @Test
    void skipsDisabledColumnsAndMissingRawColumn() {
        String sql = "insert into `products`(`customerName`,`quantity`) values(?,?)";
        var indices = Map.of("customerName", 1, "quantity", 2);
        checkInsert(false, false, null, sql, indices);
        checkInsert(false, true, null, sql, indices);
        columns.put("raw_column", "String");
        checkInsert(false, false, "raw_column", sql, indices);
    }

    @Test
    void includesConfiguredRawColumn() {
        columns.put("raw_column", "String");
        checkInsert(false, true, "raw_column", "insert into `products`(`customerName`,`quantity`,`raw_column`) values(?,?,?)",
                Map.of("customerName", 1, "quantity", 2, "raw_column", 3));
    }
}
