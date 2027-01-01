package com.kennylee.rocketmqmcp;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Resolves multi-connection configuration from environment variables:
 * ROCKETMQ_CONNECTIONS (JSON map), ROCKETMQ_CONFIG (JSON file), ROCKETMQ_DEFAULT_CONNECTION,
 * or single-connection fallback via ROCKETMQ_NAMESRV_ADDR / NAMESRV_ADDR.
 */
public class AppConfig {
    public static final String DEFAULT_CONNECTION_NAME = "default";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Map<String, ConnectionConfig> connections;
    private String defaultConnectionName;

    public AppConfig(Map<String, ConnectionConfig> connections, String defaultConnectionName) {
        if (connections == null || connections.isEmpty()) {
            throw new ConfigException("No RocketMQ connections configured");
        }
        this.connections = Collections.unmodifiableMap(new LinkedHashMap<>(connections));
        for (ConnectionConfig cfg : this.connections.values()) {
            if (cfg.name() == null || cfg.name().isBlank()) {
                throw new ConfigException("Connection name must not be blank");
            }
            if (cfg.namesrvAddr() == null || cfg.namesrvAddr().isBlank()) {
                throw new ConfigException("Connection '" + cfg.name() + "' is missing namesrvAddr");
            }
        }
        if (defaultConnectionName == null || defaultConnectionName.isBlank()) {
            defaultConnectionName = this.connections.containsKey(DEFAULT_CONNECTION_NAME)
                    ? DEFAULT_CONNECTION_NAME : this.connections.keySet().iterator().next();
        }
        if (!this.connections.containsKey(defaultConnectionName)) {
            throw new ConfigException("Default connection '" + defaultConnectionName + "' is not defined in connections: "
                    + this.connections.keySet());
        }
        this.defaultConnectionName = defaultConnectionName;
    }

    public static AppConfig fromEnv() {
        return fromEnv(System.getenv());
    }

    public static AppConfig fromEnv(Map<String, String> env) {
        String connectionsJson = trimToNull(env.get("ROCKETMQ_CONNECTIONS"));
        String configFile = trimToNull(env.get("ROCKETMQ_CONFIG"));
        String defaultConnection = trimToNull(env.get("ROCKETMQ_DEFAULT_CONNECTION"));

        if (connectionsJson != null) {
            ParsedConnections parsed = parseConnectionsJson(connectionsJson);
            String effectiveDefault = defaultConnection != null ? defaultConnection : parsed.defaultConnection;
            return new AppConfig(parsed.connections, effectiveDefault);
        }
        if (configFile != null) {
            String content;
            try {
                content = Files.readString(Path.of(configFile));
            } catch (IOException e) {
                throw new ConfigException("Cannot read ROCKETMQ_CONFIG file: " + configFile + ": " + e.getMessage(), e);
            }
            ParsedConnections parsed = parseConnectionsJson(content);
            String effectiveDefault = defaultConnection != null ? defaultConnection : parsed.defaultConnection;
            return new AppConfig(parsed.connections, effectiveDefault);
        }

        String namesrvAddr = trimToNull(env.get("ROCKETMQ_NAMESRV_ADDR"));
        if (namesrvAddr == null) {
            namesrvAddr = trimToNull(env.get("NAMESRV_ADDR"));
        }
        if (namesrvAddr == null) {
            namesrvAddr = "127.0.0.1:9876"; // placeholder: allow MCP initialize/tools/list before config is injected
        }
        boolean readOnly = parseBoolean(env.get("ROCKETMQ_READ_ONLY"), true);
        String ak = trimToNull(env.get("ROCKETMQ_ACCESS_KEY"));
        String sk = trimToNull(env.get("ROCKETMQ_SECRET_KEY"));
        Map<String, ConnectionConfig> map = new LinkedHashMap<>();
        map.put(DEFAULT_CONNECTION_NAME,
                new ConnectionConfig(DEFAULT_CONNECTION_NAME, namesrvAddr, readOnly, ak, sk));
        String effectiveDefault = defaultConnection != null ? defaultConnection : DEFAULT_CONNECTION_NAME;
        return new AppConfig(map, effectiveDefault);
    }

    private record ParsedConnections(Map<String, ConnectionConfig> connections, String defaultConnection) {
    }

    private static ParsedConnections parseConnectionsJson(String json) {
        try {
            JsonNode root = MAPPER.readTree(json);
            if (root == null || !root.isObject()) {
                throw new ConfigException("Connections JSON must be an object");
            }
            JsonNode connsNode = root.get("connections");
            String fileDefault = null;
            if (connsNode == null) {
                connsNode = root;
            } else {
                if (!connsNode.isObject()) {
                    throw new ConfigException("'connections' field must be a JSON object");
                }
                JsonNode defNode = root.get("defaultConnection");
                if (defNode != null && defNode.isTextual()) {
                    fileDefault = trimToNull(defNode.asText());
                }
            }

            Map<String, ConnectionConfig> result = new LinkedHashMap<>();
            for (var entry : connsNode.properties()) {
                String name = entry.getKey();
                JsonNode node = entry.getValue();
                if (!node.isObject()) {
                    throw new ConfigException("Connection '" + name + "' must be a JSON object");
                }
                String namesrvAddr = textOrNull(node, "namesrvAddr");
                if (namesrvAddr == null) {
                    namesrvAddr = textOrNull(node, "namesrv");
                }
                boolean readOnly = true;
                if (node.has("readOnly") && !node.get("readOnly").isNull()) {
                    JsonNode ro = node.get("readOnly");
                    readOnly = ro.isBoolean() ? ro.asBoolean() : parseBoolean(ro.asText(), true);
                }
                String accessKey = textOrNull(node, "accessKey");
                String secretKey = textOrNull(node, "secretKey");
                if (accessKey != null || secretKey != null) {
                    result.put(name, new ConnectionConfig(name, namesrvAddr, readOnly, accessKey, secretKey));
                } else {
                    result.put(name, new ConnectionConfig(name, namesrvAddr, readOnly, null, null));
                }
            }
            return new ParsedConnections(result, fileDefault);
        } catch (IOException e) {
            throw new ConfigException("Invalid RocketMQ connections JSON: " + e.getMessage(), e);
        }
    }

    private static String textOrNull(JsonNode node, String field) {
        JsonNode v = node.get(field);
        if (v == null || v.isNull() || !v.isTextual()) {
            return null;
        }
        return trimToNull(v.asText());
    }

    private static boolean parseBoolean(String value, boolean defaultValue) {
        String s = trimToNull(value);
        if (s == null) {
            return defaultValue;
        }
        return switch (s.toLowerCase()) {
            case "true", "1", "yes", "y" -> true;
            case "false", "0", "no", "n" -> false;
            default -> defaultValue;
        };
    }

    private static String trimToNull(String s) {
        if (s == null) {
            return null;
        }
        String t = s.trim();
        return t.isEmpty() ? null : t;
    }

    public Map<String, ConnectionConfig> getConnections() {
        return connections;
    }

    public List<String> getConnectionNames() {
        return List.copyOf(connections.keySet());
    }

    public String getDefaultConnectionName() {
        return defaultConnectionName;
    }

    public synchronized String switchDefaultConnection(String name) {
        getRequired(name);
        this.defaultConnectionName = name;
        return name;
    }

    public ConnectionConfig getRequired(String name) {
        ConnectionConfig cfg = connections.get(name);
        if (cfg == null) {
            throw new IllegalArgumentException("Unknown connection '" + name + "'. Available connections: " + connections.keySet());
        }
        return cfg;
    }

    public ConnectionConfig resolveConnection(String requestedConnection) {
        if (requestedConnection == null || requestedConnection.isBlank()) {
            return getRequired(defaultConnectionName);
        }
        return getRequired(requestedConnection.trim());
    }

    public Map<String, Object> describeConnection(ConnectionConfig cfg) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("name", cfg.name());
        m.put("namesrvAddr", cfg.namesrvAddr());
        m.put("readOnly", cfg.readOnly());
        m.put("hasAcl", cfg.hasAcl());
        m.put("isDefault", cfg.name().equals(defaultConnectionName));
        return m;
    }
}
