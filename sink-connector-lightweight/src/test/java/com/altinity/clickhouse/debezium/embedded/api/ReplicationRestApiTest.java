package com.altinity.clickhouse.debezium.embedded.api;

import com.altinity.clickhouse.debezium.embedded.AppInjector;
import com.altinity.clickhouse.debezium.embedded.cdc.ReplicationStatusSingleton;
import com.google.inject.Guice;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ReplicationRestApiTest {
    @Test
    void rejectsLiveChangesAndReturnsStartupValidationFailures() throws Exception {
        Properties props = new Properties();
        props.setProperty("metrics.enable", "false");
        props.setProperty("offset.storage.jdbc.url", "jdbc:clickhouse://localhost:8123/meta");
        props.setProperty("offset.storage.jdbc.offset.table.ddl", "CREATE TABLE %s (id String) ENGINE=Memory");
        var status = ReplicationStatusSingleton.getInstance();
        var api = DebeziumEmbeddedRestApi.createRestApi(props, Guice.createInjector(new AppInjector()), new Properties());
        api.start("127.0.0.1", 0);
        String base = "http://127.0.0.1:" + api.port();
        try (var client = HttpClient.newHttpClient()) {
            status.setIsReplicationRunning(true);
            for (String path : List.of("/binlog", "/lsn", "/offsets", "/schema-history")) {
                var request = HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(5));
                if (path.equals("/binlog") || path.equals("/lsn")) {
                    request.POST(HttpRequest.BodyPublishers.ofString("{}"));
                } else {
                    request.DELETE();
                }
                assertEquals(400, client.send(request.build(), HttpResponse.BodyHandlers.ofString()).statusCode(), path);
            }
            status.setIsReplicationRunning(false);
            for (String path : List.of("/start", "/restart")) {
                var request = HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(5)).GET().build();
                var response = client.send(request, HttpResponse.BodyHandlers.ofString());
                assertEquals(500, response.statusCode(), path);
                assertEquals("Failed to start replication", response.body());
            }
        } finally {
            status.setIsReplicationRunning(false);
            api.stop();
        }
    }
}
