package com.altinity.clickhouse.debezium.embedded.config;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Properties;

public class ConfigLoaderTest {

    @Test
    void acceptsUnquotedReplicationFlag(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var file = directory.resolve("config.yml");
        java.nio.file.Files.writeString(file, "auto.create.tables.replicated: true\n");
        var props = new ConfigLoader().loadFromFile(file.toString());
        Assertions.assertEquals("true", props.getProperty("auto.create.tables.replicated"));
    }

    @Test
    @DisplayName("Unit test to validate loading of config.yml into the application")
    public void testLoad() {
        ConfigLoader loader = new ConfigLoader();
        Properties props = loader.load("config.yml");

        Assertions.assertNotNull(props);
    }
}
