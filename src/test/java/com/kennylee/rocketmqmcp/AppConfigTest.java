package com.kennylee.rocketmqmcp;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AppConfigTest {

    @TempDir
    Path tempDir;

    @Test
    void parsesConnectionsJsonWithReadOnlyDefaultTrueAndDefaultConnection() {
        // given
        Map<String, String> env = new HashMap<>();
        env.put("ROCKETMQ_CONNECTIONS", """
                {
                  "dev": {"namesrvAddr": "dev-ns:9876", "readOnly": false},
                  "prod": {"namesrvAddr": "prod-ns:9876", "secretKey": "super-secret-sk", "accessKey": "my-ak"}
                }
                """);
        env.put("ROCKETMQ_DEFAULT_CONNECTION", "prod");

        // when
        AppConfig config = AppConfig.fromEnv(env);
        Map<String, Object> desc = config.describeConnection(config.getRequired("prod"));

        // then
        assertEquals("prod", config.getDefaultConnectionName());
        assertEquals(2, config.getConnections().size());
        assertFalse(config.getRequired("dev").readOnly());
        assertTrue(config.getRequired("prod").readOnly());
        assertTrue(config.getRequired("prod").hasAcl());
        assertFalse(config.getRequired("dev").hasAcl());
        assertEquals("prod", desc.get("name"));
        assertEquals("prod-ns:9876", desc.get("namesrvAddr"));
        assertEquals(true, desc.get("readOnly"));
        assertEquals(true, desc.get("hasAcl"));
        assertFalse(desc.containsKey("secretKey"));
        assertFalse(desc.containsKey("accessKey"));
        assertFalse(desc.toString().contains("super-secret-sk"));
    }

    @Test
    void parsesWrappedConfigFileAndEnvOverridesFileDefault() throws Exception {
        // given
        Path file = tempDir.resolve("rmq.json");
        Files.writeString(file, """
                {
                  "defaultConnection": "first",
                  "connections": {
                    "first": {"namesrvAddr": "a:9876"},
                    "second": {"namesrvAddr": "b:9876", "readOnly": false}
                  }
                }
                """);
        Map<String, String> env = new HashMap<>();
        env.put("ROCKETMQ_CONFIG", file.toString());

        // when
        AppConfig fromFile = AppConfig.fromEnv(env);
        env.put("ROCKETMQ_DEFAULT_CONNECTION", "second");
        AppConfig overridden = AppConfig.fromEnv(env);

        // then
        assertEquals("first", fromFile.getDefaultConnectionName());
        assertTrue(fromFile.getRequired("first").readOnly());
        assertEquals("second", overridden.getDefaultConnectionName());
    }

    @Test
    void singleConnectionFallbackUsesNamesrvAndReadOnlyEnv() {
        // given
        Map<String, String> env = new HashMap<>();
        env.put("NAMESRV_ADDR", "fallback:9876");

        // when
        AppConfig defaultFallback = AppConfig.fromEnv(env);
        env.put("ROCKETMQ_NAMESRV_ADDR", "explicit:9876");
        env.put("ROCKETMQ_READ_ONLY", "false");
        env.put("ROCKETMQ_ACCESS_KEY", "ak");
        env.put("ROCKETMQ_SECRET_KEY", "sk");
        AppConfig explicit = AppConfig.fromEnv(env);

        // then
        assertEquals("default", defaultFallback.getDefaultConnectionName());
        assertEquals("fallback:9876", defaultFallback.getRequired("default").namesrvAddr());
        assertTrue(defaultFallback.getRequired("default").readOnly());
        assertEquals("explicit:9876", explicit.getRequired("default").namesrvAddr());
        assertFalse(explicit.getRequired("default").readOnly());
        assertTrue(explicit.getRequired("default").hasAcl());
    }

    @Test
    void throwsOnMissingConfigOrUnknownDefaultOrUnknownConnection() {
        // given
        Map<String, String> badDefault = new HashMap<>();
        badDefault.put("ROCKETMQ_CONNECTIONS", "{\"a\":{\"namesrvAddr\":\"a:9876\"}}");
        badDefault.put("ROCKETMQ_DEFAULT_CONNECTION", "nope");
        AppConfig cfg = AppConfig.fromEnv(Map.of("ROCKETMQ_CONNECTIONS", "{\"a\":{\"namesrvAddr\":\"a:9876\"}}"));

        // when & then
        assertThrows(ConfigException.class, () -> AppConfig.fromEnv(badDefault));
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> cfg.resolveConnection("missing"));
        assertTrue(ex.getMessage().contains("missing"));

        // Empty env produces an unreachable read-only placeholder so MCP can list tools.
        AppConfig empty = AppConfig.fromEnv(Map.of());
        assertEquals("default", empty.getDefaultConnectionName());
        assertTrue(empty.resolveConnection("default").readOnly());
    }
}
