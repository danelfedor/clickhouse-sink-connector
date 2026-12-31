package com.altinity.clickhouse.debezium.embedded.config;

import org.yaml.snakeyaml.Yaml;

import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.InputStream;
import java.util.Map;
import java.util.Properties;

public class ConfigLoader {

    public Properties load(String resourceFileName) {
        InputStream fis = this.getClass()
                .getClassLoader()
                .getResourceAsStream(resourceFileName);

        return readProperties(fis);
    }

    public Properties loadFromFile(String fileName) throws FileNotFoundException {
        return readProperties(new FileInputStream(fileName));
    }

    private Properties readProperties(InputStream input) {
        try (input) {
            Map<String, Object> yamlFile = new Yaml().load(input);
            Properties props = new Properties();
            yamlFile.forEach((key, value) -> {
                // YAML permits both true and "true" for connector flags.
                if (value instanceof Boolean || value instanceof Number) {
                    props.setProperty(key, value.toString());
                } else if (value instanceof String text) {
                    props.setProperty(key, text.replace("\"", ""));
                } else {
                    throw new IllegalArgumentException("Expected a scalar value for " + key);
                }
            });
            return props;
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }
}
