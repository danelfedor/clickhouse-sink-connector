package com.altinity.clickhouse.sink.connector.db;

import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class BaseDbWriterTest {
    @Test
    void testSplitJdbcProperties() {
        Properties properties = BaseDbWriter.splitJdbcProperties("max_buffer_size=1000000,socket_timeout=10000, value=a=b,empty=");
        assertEquals("1000000", properties.getProperty("max_buffer_size"));
        assertEquals("10000", properties.getProperty("socket_timeout"));
        assertEquals("a=b", properties.getProperty("value"));
        assertEquals("", properties.getProperty("empty"));
        assertThrows(IllegalArgumentException.class, () -> BaseDbWriter.splitJdbcProperties("invalid"));
    }
}
