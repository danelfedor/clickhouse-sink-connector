package com.altinity.clickhouse.debezium.embedded.cdc;

import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.json.simple.parser.ParseException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import java.util.List;

import static org.junit.Assert.assertTrue;

public class DebeziumChangeEventCaptureTest {

    @Test
    void testOffsetKeyUsesConfiguredNameAndTopicPrefix() {
        var props = new java.util.Properties();
        props.setProperty("name", "replica-one");
        props.setProperty("topic.prefix", "source-1");
        var storage = new DebeziumOffsetStorage();
        assertEquals("[\"replica-one\",{\"server\":\"source-1\"}]", storage.getOffsetKey(props));
        assertEquals("`sales-db`.`offsets`", DebeziumOffsetStorage.quotedTable("sales-db.offsets"));
        assertEquals("`offsets`", DebeziumOffsetStorage.quotedTable("offsets"));
    }

    @Test
    void lsnKeepsHighBitsWithoutPreviousOffset() throws ParseException {
        var storage = new DebeziumOffsetStorage();
        var json = new org.json.simple.parser.JSONParser();
        for (String record : new String[]{null, ""}) {
            var offset = (org.json.simple.JSONObject) json.parse(storage.updateLsnInformation(record, "1/0000000A"));
            assertEquals(4294967306L, offset.get("lsn"));
            assertEquals(4294967306L, offset.get("lsn_proc"));
        }
    }

    @Test
    @DisplayName("Unit test to check if the LSN record is created properly")
    public void testUpdateBingLogInformation() throws ParseException {
        String record = "{\"transaction_id\":null,\"ts_sec\":1687278006,\"file\":\"mysql-bin.000003\",\"pos\":1156385,\"gtids\":\"30fd82c7-0f86-11ee-9e3b-0242c0a86002:1-2442\",\"row\":1,\"server_id\":266,\"event\":2}";

        String updatedRecord = new DebeziumOffsetStorage().updateBinLogInformation(record , "mysql-bin.001", "1222", "232232323");

        assertTrue(updatedRecord.equalsIgnoreCase("{\"transaction_id\":null,\"ts_sec\":1687278006,\"file\":\"mysql-bin.001\",\"pos\":\"1222\",\"gtids\":\"232232323\",\"row\":1,\"server_id\":266,\"event\":2}"));
    }

    @Test
    @DisplayName("Unit test to check if the LSN record is updated properly when provided in string format and long format")
    public void testUpdateLsn() throws ParseException {
        String record = "{\"transaction_id\":null,\"lsn_proc\":27485360,\"messageType\":\"UPDATE\",\"lsn\":27485360,\"txId\":743,\"ts_usec\":1687876724804733}";

        String updatedRecord = new DebeziumOffsetStorage().updateLsnInformation(record, "0/1A38FA0");

        assertTrue(updatedRecord.equalsIgnoreCase("{\"transaction_id\":null,\"lsn_proc\":27496352,\"messageType\":\"UPDATE\",\"lsn\":27496352,\"txId\":743,\"ts_usec\":1687876724804733}"));

        String updatedRecordLong = new DebeziumOffsetStorage().updateLsnInformation(record, "27496352");
        assertTrue(updatedRecordLong.equalsIgnoreCase("{\"transaction_id\":null,\"lsn_proc\":27496352,\"messageType\":\"UPDATE\",\"lsn\":27496352,\"txId\":743,\"ts_usec\":1687876724804733}"));

    }


    public static Struct getKafkaStruct() {
        Schema kafkaConnectSchema = SchemaBuilder
                .struct()
                .field("first_name", Schema.STRING_SCHEMA)
                .field("last_name", Schema.STRING_SCHEMA)
                .field("quantity", Schema.INT32_SCHEMA)
                .field("amount", Schema.FLOAT64_SCHEMA)
                .field("employed", Schema.BOOLEAN_SCHEMA)
                .build();

        Struct kafkaConnectStruct = new Struct(kafkaConnectSchema);
        kafkaConnectStruct.put("first_name", "John");
        kafkaConnectStruct.put("last_name", "Doe");
        kafkaConnectStruct.put("quantity", 100);
        kafkaConnectStruct.put("amount", 23.223);
        kafkaConnectStruct.put("employed", true);


        return kafkaConnectStruct;
    }

    private ClickHouseStruct event(long sourceMillis) {
        ClickHouseStruct event = new ClickHouseStruct(10, "topic", getKafkaStruct(), 2,
                100L, null, getKafkaStruct(), null, ClickHouseConverter.CDC_OPERATION.CREATE);
        event.setTs_ms(sourceMillis);
        return event;
    }

    @Test
    void sequenceContinuesAcrossBatchesAndResetsAtNextSourceMillisecond() {
        ClickHouseStruct first = event(3000);
        ClickHouseStruct second = event(3000);
        ClickHouseStruct third = event(3000);
        ClickHouseStruct next = event(3001);
        DebeziumChangeEventCapture.addVersion(List.of(event(2999), first, second));
        DebeziumChangeEventCapture.addVersion(List.of());
        DebeziumChangeEventCapture.addVersion(List.of(third, next));
        assertEquals(0, first.getSequenceNumber());
        assertEquals(1, second.getSequenceNumber());
        assertEquals(2, third.getSequenceNumber());
        assertEquals(0, next.getSequenceNumber());
    }
}
