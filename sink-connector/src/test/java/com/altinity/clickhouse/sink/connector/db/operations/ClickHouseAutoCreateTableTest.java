package com.altinity.clickhouse.sink.connector.db.operations;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.db.BaseDbWriter;
import com.altinity.clickhouse.sink.connector.db.DbWriter;
import com.altinity.clickhouse.sink.connector.db.HikariDbSource;
import com.clickhouse.data.ClickHouseDataType;
import io.debezium.data.Json;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.Assert;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.ClickHouseContainer;
import org.testcontainers.containers.wait.strategy.HttpWaitStrategy;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

public class ClickHouseAutoCreateTableTest {

    private final Map<String, String> columnToDataTypesMap = getExpectedColumnToDataTypesMap();

    @Test
    void optionalColumnsAndMetadataNames() {
        Field[] fields = {new Field("id", 0, Schema.INT32_SCHEMA),
                new Field("is_deleted", 1, Schema.OPTIONAL_STRING_SCHEMA)};
        String sql = new ClickHouseAutoCreateTable().createTableSyntax(new ArrayList<>(java.util.List.of("id")), "items", "sales",
                fields, Map.of("id", "Int32", "is_deleted", "String"), true, false, null);
        Assert.assertEquals("CREATE TABLE IF NOT EXISTS sales.`items`(`id` Int32,`is_deleted` Nullable(String)," +
                "`_version` UInt64,`__is_deleted` UInt8) Engine=ReplacingMergeTree(_version,__is_deleted) " +
                "PRIMARY KEY(id) ORDER BY(id) SETTINGS storage_policy = 'policy_1', allow_nullable_key = 1", sql);
    }

    protected Field[] createFields() {
        ArrayList<Field> fields = new ArrayList<>();
        fields.add(new Field("customerName", 0, Schema.STRING_SCHEMA));
        fields.add(new Field("occupation", 1, Schema.STRING_SCHEMA));
        fields.add(new Field("quantity", 2, Schema.INT32_SCHEMA));
        fields.add(new Field("amount_1", 3, Schema.FLOAT32_SCHEMA));
        fields.add(new Field("amount", 4, Schema.FLOAT64_SCHEMA));
        fields.add(new Field("employed", 5, Schema.BOOLEAN_SCHEMA));
        fields.add(new Field("blob_storage", 6, SchemaBuilder.type(Schema.BYTES_SCHEMA.type()).
                name(Decimal.LOGICAL_NAME).build()));

        Schema decimalSchema = SchemaBuilder.type(Schema.BYTES_SCHEMA.type()).parameter("scale", "10")
                        .parameter("connect.decimal.precision", "30")
                                .name(Decimal.LOGICAL_NAME).build();

        fields.add(new Field("blob_storage_scale", 7, decimalSchema));
        fields.add(new Field("json_output", 8, Json.schema()));
        fields.add(new Field("max_amount", 9, Schema.FLOAT64_SCHEMA));

        Field[] result = new Field[fields.size()];
        fields.toArray(result);
        return result;
    }

    protected static Map<String, String> getExpectedColumnToDataTypesMap() {

        Map<String, String> columnToDataTypesMap = new HashMap<>();
        columnToDataTypesMap.put("customerName", ClickHouseDataType.String.name());
        columnToDataTypesMap.put("occupation", ClickHouseDataType.String.name());
        columnToDataTypesMap.put("quantity", ClickHouseDataType.Int32.name());
        columnToDataTypesMap.put("amount_1", ClickHouseDataType.Float32.name());
        columnToDataTypesMap.put("amount", ClickHouseDataType.Float64.name());
        columnToDataTypesMap.put("employed", ClickHouseDataType.Bool.name());
        columnToDataTypesMap.put("blob_storage", ClickHouseDataType.String.name());
        columnToDataTypesMap.put("blob_storage_scale", ClickHouseDataType.Decimal.name());
        columnToDataTypesMap.put("json_output", ClickHouseDataType.JSON.name());

        columnToDataTypesMap.put("max_amount", ClickHouseDataType.Float64.name());


        return columnToDataTypesMap;
    }

    @Test
    public void getColumnNameToCHDataTypeMappingTest() {
        ClickHouseAutoCreateTable act = new ClickHouseAutoCreateTable();
        Field[] fields = createFields();
        Map<String, String> colNameToDataTypeMap = act.getColumnNameToCHDataTypeMapping(fields);

        Map<String, String> expectedColNameToDataTypeMap = getExpectedColumnToDataTypesMap();

       // Assert.assertTrue(colNameToDataTypeMap.equals(expectedColNameToDataTypeMap));
        Assert.assertFalse(colNameToDataTypeMap.isEmpty());
    }

    @Test
    public void testCreateTableSyntax() {
        ArrayList<String> primaryKeys = new ArrayList<>();
        primaryKeys.add("customerName");

        ClickHouseAutoCreateTable act = new ClickHouseAutoCreateTable();

        String query = act.createTableSyntax(primaryKeys, "auto_create_table", "employees",
                createFields(), this.columnToDataTypesMap, false, false, null);
        System.out.println("QUERY" + query);
        Assert.assertTrue(query.equalsIgnoreCase("CREATE TABLE IF NOT EXISTS employees.`auto_create_table`(`customerName` String,`occupation` String,`quantity` Int32,`amount_1` Float32,`amount` Float64,`employed` Bool,`blob_storage` String,`blob_storage_scale` Decimal,`json_output` JSON,`max_amount` Float64,`_sign` Int8,`_version` UInt64) ENGINE = ReplacingMergeTree(_version) PRIMARY KEY(customerName) ORDER BY(customerName) SETTINGS storage_policy = 'policy_1', allow_nullable_key = 1"));
    }

    @Test
    public void testCreateTableEmptyPrimaryKey() {

        ClickHouseAutoCreateTable act = new ClickHouseAutoCreateTable();

        String query = act.createTableSyntax(null, "auto_create_table", "employees", createFields(),
                this.columnToDataTypesMap, false, false, null);

        String expectedQuery = "CREATE TABLE IF NOT EXISTS employees.`auto_create_table`(`customerName` String,`occupation` String,`quantity` Int32,`amount_1` Float32,`amount` Float64,`employed` Bool,`blob_storage` String,`blob_storage_scale` Decimal,`json_output` JSON,`max_amount` Float64) Engine=MergeTree ORDER BY tuple() SETTINGS storage_policy = 'policy_1', allow_nullable_key = 1";
        Assert.assertTrue(query.equalsIgnoreCase(expectedQuery));
    }
    @Test
    public void testCreateTableMultiplePrimaryKeys() {
        ArrayList<String> primaryKeys = new ArrayList<>();
        primaryKeys.add("customer_id");
        primaryKeys.add("customer_name");

        ClickHouseAutoCreateTable act = new ClickHouseAutoCreateTable();

        String query = act.createTableSyntax(primaryKeys, "auto_create_table", "customers", createFields(),
                this.columnToDataTypesMap, false, false, null);

        String expectedQuery = "CREATE TABLE IF NOT EXISTS customers.`auto_create_table`(`customerName` String,`occupation` String,`quantity` Int32,`amount_1` Float32,`amount` Float64,`employed` Bool,`blob_storage` String,`blob_storage_scale` Decimal,`json_output` JSON,`max_amount` Float64) Engine=MergeTree ORDER BY tuple() SETTINGS storage_policy = 'policy_1', allow_nullable_key = 1";
        Assert.assertTrue(query.equalsIgnoreCase(expectedQuery));
        System.out.println(query);
    }

    @Test
    public void testIsPrimaryKeyColumnPresent()    {
        ArrayList<String> primaryKeys = new ArrayList<>();
        primaryKeys.add("customerName");
        primaryKeys.add("id");

        ArrayList<String> primaryKeys2 = new ArrayList<>();
        primaryKeys2.add("customerName2");
        primaryKeys2.add("id2");

        ClickHouseAutoCreateTable act = new ClickHouseAutoCreateTable();

        Map<String, String> columnToDataTypesMap = new HashMap<>();
        columnToDataTypesMap.put("customerName", ClickHouseDataType.String.name());
        columnToDataTypesMap.put("occupation", ClickHouseDataType.String.name());
        columnToDataTypesMap.put("quantity", ClickHouseDataType.Int32.name());
        columnToDataTypesMap.put("amount_1", ClickHouseDataType.Float32.name());
        columnToDataTypesMap.put("id", ClickHouseDataType.Int8.name());

        Assert.assertTrue(act.isPrimaryKeyColumnPresent(primaryKeys, columnToDataTypesMap));
        Assert.assertFalse(act.isPrimaryKeyColumnPresent(primaryKeys2, columnToDataTypesMap));
    }

    @Test
    @Tag("IntegrationTest")
    @Disabled
    public void testCreateNewTable() {
        try (ClickHouseContainer clickHouseContainer = new ClickHouseContainer("clickhouse/clickhouse-server:24.8.8")
                .withInitScript("./init_clickhouse.sql").waitingFor(new HttpWaitStrategy().forPort(8123))) {
            clickHouseContainer.start();
            String dbHostName = clickHouseContainer.getHost();
            Integer port = clickHouseContainer.getFirstMappedPort();
            String database = "test";
            String userName = clickHouseContainer.getUsername();
            String password = clickHouseContainer.getPassword();
            String tableName = "employees";


            String jdbcUrl = BaseDbWriter.getConnectionString(dbHostName, port, database);
            Connection conn = DbWriter.createConnection(jdbcUrl, BaseDbWriter.DATABASE_CLIENT_NAME, userName, password,
                    BaseDbWriter.SYSTEM_DB, new ClickHouseSinkConnectorConfig(new HashMap<>()));



            DbWriter writer = new DbWriter(dbHostName, port, database, tableName, userName, password,
                    new ClickHouseSinkConnectorConfig(new HashMap<>()), null, conn);

            ClickHouseAutoCreateTable act = new ClickHouseAutoCreateTable();
            ArrayList<String> primaryKeys = new ArrayList<>();
            primaryKeys.add("customerName");

            try {
                act.createNewTable(primaryKeys, "auto_create_table", "default", this.createFields(), writer.getConnection(),
                        false, false, null);
            } catch(SQLException se) {
                Assert.assertTrue(false);
            }
        } finally {
            HikariDbSource.close();
        }
    }
}
