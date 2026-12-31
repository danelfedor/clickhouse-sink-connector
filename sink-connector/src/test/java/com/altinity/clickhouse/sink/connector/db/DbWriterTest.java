package com.altinity.clickhouse.sink.connector.db;

import com.altinity.clickhouse.sink.connector.ClickHouseSinkConnectorConfig;
import com.altinity.clickhouse.sink.connector.converters.ClickHouseConverter;
import com.altinity.clickhouse.sink.connector.db.batch.GroupInsertQueryWithBatchRecords;
import com.altinity.clickhouse.sink.connector.db.batch.PreparedStatementExecutor;
import com.altinity.clickhouse.sink.connector.model.ClickHouseStruct;
import com.clickhouse.data.ClickHouseDataType;
import java.sql.DriverManager;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.Assert;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.ClickHouseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.ZoneId;
import java.util.*;

@Testcontainers
public class DbWriterTest {

    static DbWriter writer;

    @Container
    private static ClickHouseContainer clickHouseContainer = new ClickHouseContainer("clickhouse/clickhouse-server:24.8.8")
            .withInitScript("./init_clickhouse.sql");

    @AfterAll
    public static void cleanup() {
        HikariDbSource.close();
    }


    @BeforeAll
    public static void init() {
        String hostName = clickHouseContainer.getHost();
        Integer port = clickHouseContainer.getFirstMappedPort();
        String database = "employees";
        String userName = "default";
        String password = "";
        String tableName = "employees";

        ClickHouseSinkConnectorConfig config= new ClickHouseSinkConnectorConfig(new HashMap<>());
        String jdbcUrl = BaseDbWriter.getConnectionString(hostName, port, database);
        Connection conn = DbWriter.createConnection(jdbcUrl, BaseDbWriter.DATABASE_CLIENT_NAME, userName, password,
                BaseDbWriter.SYSTEM_DB, config);
        writer = new DbWriter(hostName, port, database, tableName, userName, password, config, null, conn);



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

    @Test
    public void testGetConnectionUrl() {

        String hostName = "remoteClickHouse";
        Integer port = 8123;
        String database = "employees";
        String connectionUrl = writer.getConnectionString(hostName, port, database);

        Assert.assertEquals(connectionUrl, "jdbc:clickhouse://remoteClickHouse:8123/employees");
    }

    @Test
    @Tag("IntegrationTest")
    public void testGetColumnsDataTypesForTable() {

        String dbHostName = clickHouseContainer.getHost();
        Integer port = clickHouseContainer.getFirstMappedPort();
        String database = "employees";
        String userName = clickHouseContainer.getUsername();
        String password = clickHouseContainer.getPassword();
        String tableName = "employees";

        String jdbcUrl = BaseDbWriter.getConnectionString(dbHostName, port, database);
        Connection conn = DbWriter.createConnection(jdbcUrl, BaseDbWriter.DATABASE_CLIENT_NAME, userName, password,
                BaseDbWriter.SYSTEM_DB, new ClickHouseSinkConnectorConfig(new HashMap<>()));

        DbWriter writer = new DbWriter(dbHostName, port, database, tableName, userName, password,
                new ClickHouseSinkConnectorConfig(new HashMap<>()), null, conn);
        DBMetadata metadata = new DBMetadata();
        Map<String, String> columnDataTypesMap = metadata.getColumnsDataTypesForTable(conn, "employees", "employees");

        Assert.assertEquals(20, columnDataTypesMap.size());
        Assert.assertTrue(columnDataTypesMap.containsKey("emp_no"));
        Assert.assertFalse(columnDataTypesMap.containsKey("emp1"));
        Map<String, String> second = metadata.getColumnsDataTypesForTable("employees", conn, "employees2",
                new ClickHouseSinkConnectorConfig(new HashMap<>()));
        Assert.assertEquals(Map.of("emp1", "Int32", "_version_employees", "UInt64"), second);
    }

    @Test
    @Tag("IntegrationTest")
    public void testGetEngineType() {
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
        MutablePair<DBMetadata.TABLE_ENGINE, String> result = new DBMetadata().getTableEngineUsingSystemTables(writer.getConnection(), "test", "employees");
        Assert.assertTrue(result.getLeft() == DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE);
        Assert.assertTrue(result.getRight().equalsIgnoreCase("_version22"));

        MutablePair<DBMetadata.TABLE_ENGINE, String> result_test = new DBMetadata().getTableEngineUsingSystemTables(writer.getConnection(), "test", "employees");
        Assert.assertTrue(result_test.getLeft() == DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE);
        Assert.assertTrue(result_test.getRight().equalsIgnoreCase("_version22"));

        MutablePair<DBMetadata.TABLE_ENGINE, String> result_employees = new DBMetadata().getTableEngineUsingSystemTables(writer.getConnection(), "employees", "employees");
        Assert.assertTrue(result_employees.getLeft() == DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE);
        Assert.assertTrue(result_employees.getRight().equalsIgnoreCase("_version_employees"));

        MutablePair<DBMetadata.TABLE_ENGINE, String> resultProducts = new DBMetadata().getTableEngineUsingSystemTables(writer.getConnection(), "default", "products");
        Assert.assertTrue(resultProducts.getLeft() == DBMetadata.TABLE_ENGINE.COLLAPSING_MERGE_TREE);
        Assert.assertTrue(resultProducts.getRight().equalsIgnoreCase("sign"));
    }

    @Test
    @Tag("IntegrationTest")
    public void testGetEngineTypeUsingSystemTables() {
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
        MutablePair< DBMetadata.TABLE_ENGINE, String> result = new DBMetadata().getTableEngineUsingSystemTables(writer.getConnection(),
                database, "employees");
        Assert.assertTrue(result.getLeft() == DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE);

        MutablePair<DBMetadata.TABLE_ENGINE, String> result_products = new DBMetadata().getTableEngineUsingSystemTables(writer.getConnection(),
                "default", "products");
        Assert.assertTrue(result_products.getLeft() == DBMetadata.TABLE_ENGINE.COLLAPSING_MERGE_TREE);

        // Table does not exist.
        MutablePair<DBMetadata.TABLE_ENGINE, String> result_registration = new DBMetadata().getTableEngineUsingSystemTables(writer.getConnection(),
                database, "registration");
        Assert.assertNull(result_registration.getLeft());

        MutablePair<DBMetadata.TABLE_ENGINE, String> ma_users_registration = new DBMetadata().getTableEngineUsingSystemTables(writer.getConnection(),
                "employees2", "ma_users");
        Assert.assertTrue(ma_users_registration.getLeft() == DBMetadata.TABLE_ENGINE.MERGE_TREE);


    }

    public static List<ClickHouseStruct> getSampleRecords() {
        List<ClickHouseStruct> records = new ArrayList<>();

        ClickHouseStruct ch1 = new ClickHouseStruct(10, "topic_1", getKafkaStruct(), 2, System.currentTimeMillis(), null, getKafkaStruct(), null, ClickHouseConverter.CDC_OPERATION.CREATE);
        ClickHouseStruct ch2 = new ClickHouseStruct(8, "topic_1", getKafkaStruct(), 2, System.currentTimeMillis() ,null, getKafkaStruct(), null, ClickHouseConverter.CDC_OPERATION.CREATE);
        ClickHouseStruct ch3 = new ClickHouseStruct(1000, "topic_1", getKafkaStruct(), 2, System.currentTimeMillis(), null, getKafkaStruct(), null, ClickHouseConverter.CDC_OPERATION.CREATE);


        ClickHouseStruct ch4 = new ClickHouseStruct(1020, "topic_1", getKafkaStruct(), 3, System.currentTimeMillis(), null, getKafkaStruct(), null, ClickHouseConverter.CDC_OPERATION.CREATE);
        ClickHouseStruct ch5 = new ClickHouseStruct(1400, "topic_2", getKafkaStruct(), 2, System.currentTimeMillis(), null, getKafkaStruct(), null, ClickHouseConverter.CDC_OPERATION.CREATE);
        ClickHouseStruct ch6 = new ClickHouseStruct(1010, "topic_2", getKafkaStruct(), 2, System.currentTimeMillis(), null, getKafkaStruct(), null, ClickHouseConverter.CDC_OPERATION.CREATE);

        ClickHouseStruct ch7 = new ClickHouseStruct(-1, "topic_2", getKafkaStruct(), 2, System.currentTimeMillis(), null, getKafkaStruct(), null, ClickHouseConverter.CDC_OPERATION.CREATE);
        ClickHouseStruct ch8 = new ClickHouseStruct(210, "topic_2", getKafkaStruct(), 2, System.currentTimeMillis(), null, getKafkaStruct(), null, ClickHouseConverter.CDC_OPERATION.CREATE);


        records.add(ch1);
        records.add(ch2);
        records.add(ch3);
        records.add(ch4);
        records.add(ch5);
        records.add(ch6);

        records.add(ch7);
        records.add(ch8);

        return records;
    }

    @Test
    public void testGroupRecords() {
        String dbHostName = clickHouseContainer.getHost();
        Integer port = clickHouseContainer.getFirstMappedPort();
        String database = "default";
        String userName = clickHouseContainer.getUsername();
        String password = clickHouseContainer.getPassword();
        String tableName = "employees";


        String connectionUrl = writer.getConnectionString(dbHostName, port, database);
        Properties properties = new Properties();
        properties.setProperty("client_name", "Test_1");

        ClickHouseSinkConnectorConfig config= new ClickHouseSinkConnectorConfig(new HashMap<>());

        //String jdbcUrl = BaseDbWriter.getConnectionString(hostName, port, database);
        Connection conn = DbWriter.createConnection(connectionUrl, BaseDbWriter.DATABASE_CLIENT_NAME, userName, password,
                BaseDbWriter.SYSTEM_DB, config);
        DbWriter dbWriter = new DbWriter(dbHostName, port, database, tableName, userName, password, config, null, conn);

        Map<MutablePair<String, Map<String, Integer>>, List<ClickHouseStruct>> queryToRecordsMap = new HashMap<>();

        Map<TopicPartition, Long> result = new HashMap<>();
        GroupInsertQueryWithBatchRecords groupInsertQueryWithBatchRecords = new GroupInsertQueryWithBatchRecords();

        DBMetadata metadata = new DBMetadata();
        boolean resultStatus =groupInsertQueryWithBatchRecords.groupQueryWithRecords(getSampleRecords()
                , queryToRecordsMap, result, config, tableName, database, dbWriter.getConnection(),
                metadata.getColumnsDataTypesForTable(conn, tableName, "employees"));

        Assert.assertTrue(result.isEmpty() == false);

        long topic_1_2_offset = result.get(new TopicPartition("topic_1", 2));
        Assert.assertTrue(topic_1_2_offset == 1000);

        long topic_1_3_offset = result.get(new TopicPartition("topic_1", 3));
        Assert.assertTrue(topic_1_3_offset == 1020);

        long topic_2_2_offset = result.get(new TopicPartition("topic_2", 2));
        Assert.assertTrue(topic_2_2_offset == 1400);

    }

    @Test
    public void testGetClickHouseDataType() {
        String database = "test";
        HashMap<String, String> colNameToDataTypeMap = new HashMap<>();
        colNameToDataTypeMap.put("Min_Date", "Nullable(Date)");
        colNameToDataTypeMap.put("MinDateTime", "DateTime64(3, 'UTC')");
        colNameToDataTypeMap.put("MaxDateTime", "Nullable(DateTime64(3))");

        PreparedStatementExecutor preparedStatementExecutor = new PreparedStatementExecutor(null, null, null, database, ZoneId.of("UTC"));

        ClickHouseDataType dt1 = preparedStatementExecutor.getClickHouseDataType("Min_Date", colNameToDataTypeMap);
        Assert.assertTrue(dt1 == ClickHouseDataType.Date);

        ClickHouseDataType dt2 = preparedStatementExecutor.getClickHouseDataType("MinDateTime", colNameToDataTypeMap);
        Assert.assertTrue(dt2 == ClickHouseDataType.DateTime64);

        ClickHouseDataType dt3 = preparedStatementExecutor.getClickHouseDataType("MaxDateTime", colNameToDataTypeMap);
        Assert.assertTrue(dt3 == ClickHouseDataType.DateTime64);
        System.out.println("");
    }
    @Test
    @Tag("IntegrationTest")
    public void testBatchArrays() throws Exception {
        String url = BaseDbWriter.getConnectionString(clickHouseContainer.getHost(),
                clickHouseContainer.getMappedPort(8123), "default");
        String sql = "INSERT INTO products(productCode, productName, productLine, productScale, productVendor, "
                + "productDescription, buyPrice, MSRP, raw_data, sign) VALUES (?,?,?,?,?,?,?,?,?,?)";
        try (Connection conn = DriverManager.getConnection(url, "default", "");
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, "123333");
            ps.setString(2, "Great product");
            ps.setString(3, "Grocery");
            ps.setString(4, "11");
            ps.setString(5, "WM");
            ps.setString(6, "Product description");
            ps.setBigDecimal(7, new java.math.BigDecimal("0.02"));
            ps.setBigDecimal(8, new java.math.BigDecimal("11.30"));
            ps.setString(9, "raw data");
            ps.setInt(10, 1);
            ps.addBatch();
            Assert.assertArrayEquals(new int[]{1}, ps.executeBatch());
            try (var stmt = conn.createStatement();
                    var rs = stmt.executeQuery("SELECT productName, buyPrice FROM products WHERE productCode='123333'")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals("Great product", rs.getString(1));
                Assert.assertEquals(0, new java.math.BigDecimal("0.02").compareTo(rs.getBigDecimal(2)));
            }
        }
    }

    @Test
    @Tag("IntegrationTest")
    public void testBatchInsert() throws Exception {
        String url = BaseDbWriter.getConnectionString(clickHouseContainer.getHost(),
                clickHouseContainer.getMappedPort(8123), "test");
        String sql = "INSERT INTO employees(emp_no,birth_date,first_name,last_name,gender,hire_date) VALUES (?,?,?,?,?,?)";
        String longName = "Long name with a comma, a quote ' and a line break\n".repeat(100);
        try (Connection conn = DriverManager.getConnection(url, "default", "");
                PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 1; i <= 4; i++) {
                ps.setInt(1, i);
                ps.setDate(2, java.sql.Date.valueOf("1970-01-01"));
                ps.setString(3, "John" + i);
                ps.setString(4, i == 3 ? longName : "Doe" + i);
                ps.setString(5, "M");
                ps.setDate(6, java.sql.Date.valueOf("2020-01-01"));
                ps.addBatch();
            }
            Assert.assertArrayEquals(new int[]{1, 1, 1, 1}, ps.executeBatch());
            try (var stmt = conn.createStatement();
                    var rs = stmt.executeQuery("SELECT last_name FROM employees WHERE emp_no = 3")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(longName, rs.getString(1));
            }
        }
    }
}
