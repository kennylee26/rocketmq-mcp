package com.kennylee.rocketmqmcp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.spec.McpSchema;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Tool registration and request dispatch for the MCP server.
 */
public class RocketMqTools {
    private final AppConfig config;
    private final RocketMqService service;
    private final ObjectMapper mapper = new ObjectMapper();

    public RocketMqTools(AppConfig config, RocketMqService service) {
        this.config = config;
        this.service = service;
    }

    public List<McpServerFeatures.SyncToolSpecification> buildTools() {
        List<McpServerFeatures.SyncToolSpecification> tools = new ArrayList<>();

        tools.add(tool("list_connections",
                "List configured RocketMQ connections (name, namesrvAddr, readOnly, hasAcl, isDefault). Never exposes secretKey.",
                schema(withConnection(props())), true,
                (args) -> ok(service.listConnections())));

        tools.add(tool("use_connection",
                "Switch the default connection used when 'connection' argument is omitted. Explicit 'connection' on other tools does not change it.",
                schema(props("connection", prop("string", "Connection name to set as default")), List.of("connection")), true,
                (args) -> {
                    try {
                        return ok(service.useConnection(str(args, "connection")));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(tool("list_clusters",
                "List RocketMQ clusters and brokers (clusterName, brokerName, brokerId where 0=master, addr).",
                schema(withConnection(props())), true,
                (args) -> {
                    try {
                        return ok(service.listClusters(optStr(args, "connection")));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(tool("list_topics",
                "List topics with optional keyword filter. System topics (%RETRY%, %DLQ%, TBW102, etc.) are excluded unless includeSystem=true.",
                schema(withConnection(props(
                        "keyword", prop("string", "Optional case-insensitive substring filter"),
                        "includeSystem", prop("boolean", "Include system topics (default false)")))), true,
                (args) -> {
                    try {
                        return ok(service.listTopics(optStr(args, "connection"), optStr(args, "keyword"), boolObj(args.get("includeSystem"))));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(tool("get_topic_route",
                "Get topic route: brokerDatas (cluster, brokerName, brokerAddrs) and queueDatas (queueNum, read/write nums, perm).",
                schema(withConnection(props("topic", prop("string", "Topic name"))), List.of("topic")), true,
                (args) -> {
                    try {
                        return ok(service.getTopicRoute(optStr(args, "connection"), str(args, "topic")));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(tool("get_topic_stats",
                "Get topic stats: per-queue minOffset/maxOffset/depth/lastTimestamp and total capacity indicators.",
                schema(withConnection(props("topic", prop("string", "Topic name"))), List.of("topic")), true,
                (args) -> {
                    try {
                        return ok(service.getTopicStats(optStr(args, "connection"), str(args, "topic")));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(tool("list_consumer_groups",
                "List consumer subscription groups merged across master brokers.",
                schema(withConnection(props())), true,
                (args) -> {
                    try {
                        return ok(service.listConsumerGroups(optStr(args, "connection")));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(tool("get_consumer_group_stats",
                "Get consumer group offset/lag stats: per-queue brokerOffset, consumerOffset, lag (brokerOffset-consumerOffset), totalLag, online status.",
                schema(withConnection(props(
                        "group", prop("string", "Consumer group name"),
                        "topic", prop("string", "Optional topic filter"))), List.of("group")), true,
                (args) -> {
                    try {
                        return ok(service.getConsumerGroupStats(optStr(args, "connection"), str(args, "group"), optStr(args, "topic")));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(tool("get_consumer_connections",
                "Get online consumer clients for a group: clientId, clientAddr, language, plus subscribed topics.",
                schema(withConnection(props("group", prop("string", "Consumer group name"))), List.of("group")), true,
                (args) -> {
                    try {
                        return ok(service.getConsumerConnections(optStr(args, "connection"), str(args, "group")));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(tool("query_messages",
                "Query messages read-only (never consumes or changes consumer offsets). Supports key query (uniq/message key) by topic+time range, or msgId lookup.",
                schema(withConnection(props(
                        "topic", prop("string", "Topic name (required unless msgId is provided)"),
                        "key", prop("string", "Optional message key (unique key or message key)"),
                        "msgId", prop("string", "Optional message ID to look up directly (via viewMessage)"),
                        "startTime", prop("string", "Epoch ms or ISO-8601 start time; default: endTime - 30m"),
                        "endTime", prop("string", "Epoch ms or ISO-8601 end time; default: now"),
                        "maxCount", Map.of("type", "integer", "description", "Max messages to return (default 10, max 50)"),
                        "maxBodyBytes", Map.of("type", "integer", "description", "Max body preview bytes (default 4096, max 65536)")))), true,
                (args) -> {
                    try {
                        return ok(service.queryMessages(optStr(args, "connection"), optStr(args, "topic"), optStr(args, "key"),
                                optStr(args, "msgId"), args.get("startTime"), args.get("endTime"),
                                intObj(args.get("maxCount")), intObj(args.get("maxBodyBytes"))));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(tool("get_message_detail",
                "Get full detail of a single message by msgId (and optional topic).",
                schema(withConnection(props(
                        "msgId", prop("string", "Message ID (msgId or unique key)"),
                        "topic", prop("string", "Optional topic name"),
                        "maxBodyBytes", Map.of("type", "integer", "description", "Max body preview bytes (default 4096)"))),
                        List.of("msgId")), true,
                (args) -> {
                    try {
                        return ok(service.getMessageDetail(optStr(args, "connection"), optStr(args, "topic"),
                                str(args, "msgId"), intObj(args.get("maxBodyBytes"))));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(writeTool("send_message",
                "Send a test message to a topic (only allowed on readOnly=false connections).",
                props("topic", prop("string", "Target topic"),
                        "body", prop("string", "Message body text (UTF-8)"),
                        "tags", prop("string", "Optional message tags"),
                        "keys", prop("string", "Optional message keys")),
                List.of("topic", "body"), false,
                (args) -> {
                    try {
                        return ok(service.sendMessage(optStr(args, "connection"), str(args, "topic"), str(args, "body"),
                                optStr(args, "tags"), optStr(args, "keys")));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        tools.add(writeTool("reset_consumer_offset",
                "DANGEROUS: Reset consumer group offset for a topic (only allowed on readOnly=false connections).",
                props("group", prop("string", "Consumer group name"),
                        "topic", prop("string", "Topic name"),
                        "resetTimestamp", prop("string", "Target timestamp (epoch ms or ISO-8601); default: now")),
                List.of("group", "topic"), false,
                (args) -> {
                    try {
                        return ok(service.resetConsumerOffset(optStr(args, "connection"), str(args, "group"),
                                str(args, "topic"), args.get("resetTimestamp")));
                    } catch (Exception e) {
                        return fail(e);
                    }
                }));

        return tools;
    }

    /** Exposed for direct unit testing of dispatch, readOnly checks and error serialization. */
    public McpSchema.CallToolResult callTool(String name, Map<String, Object> arguments) {
        Map<String, Object> args = arguments == null ? Map.of() : arguments;
        switch (name) {
            case "list_connections":
                return ok(service.listConnections());
            case "use_connection":
                try {
                    return ok(service.useConnection(str(args, "connection")));
                } catch (Exception e) {
                    return fail(e);
                }
            default:
                for (var spec : buildTools()) {
                    if (spec.tool().name().equals(name)) {
                        return spec.callHandler().apply(null,
                                new McpSchema.CallToolRequest(name, args));
                    }
                }
                return error("Unknown tool: " + name);
        }
    }

    private interface ToolBody {
        McpSchema.CallToolResult run(Map<String, Object> args) throws Exception;
    }

    private McpServerFeatures.SyncToolSpecification tool(String name, String description, McpSchema.JsonSchema schema,
                                                        boolean readOnlyHint, ToolBody body) {
        McpSchema.Tool tool = McpSchema.Tool.builder()
                .name(name)
                .description(description)
                .inputSchema(schema)
                .annotations(new McpSchema.ToolAnnotations(null, readOnlyHint, false, true, false, false))
                .build();
        return McpServerFeatures.SyncToolSpecification.builder()
                .tool(tool)
                .callHandler((exchange, request) -> {
                    try {
                        return body.run(request.arguments() == null ? Map.of() : request.arguments());
                    } catch (Exception e) {
                        return fail(e);
                    }
                })
                .build();
    }

    private McpServerFeatures.SyncToolSpecification writeTool(String name, String description, Map<String, Object> properties,
                                                            List<String> required, boolean readOnlyHint, ToolBody body) {
        // Wrap handler so readOnly is checked in a uniform place via service (also checked inside service methods).
        Map<String, Object> allProps = new LinkedHashMap<>();
        allProps.put("connection", prop("string", "Optional connection name (uses default connection if omitted; does not switch default)"));
        allProps.putAll(properties);
        McpSchema.JsonSchema schema = schema(allProps, required);
        McpSchema.Tool tool = McpSchema.Tool.builder()
                .name(name)
                .description(description)
                .inputSchema(schema)
                .annotations(new McpSchema.ToolAnnotations(null, readOnlyHint, true, false, true, false))
                .build();
        return McpServerFeatures.SyncToolSpecification.builder()
                .tool(tool)
                .callHandler((exchange, request) -> {
                    try {
                        String connName = optStr(request.arguments(), "connection");
                        ConnectionConfig cfg = config.resolveConnection(connName);
                        RocketMqService.ensureWritable(cfg, name);
                        return body.run(request.arguments() == null ? Map.of() : request.arguments());
                    } catch (Exception e) {
                        return fail(e);
                    }
                })
                .build();
    }

    private McpSchema.CallToolResult ok(Object payload) {
        try {
            String json = mapper.writerWithDefaultPrettyPrinter().writeValueAsString(payload);
            return McpSchema.CallToolResult.builder()
                    .addTextContent(json)
                    .isError(false)
                    .build();
        } catch (JsonProcessingException e) {
            return error("Failed to serialize result: " + e.getMessage());
        }
    }

    private McpSchema.CallToolResult fail(Exception e) {
        return error(RocketMqService.rootMessage(e));
    }

    private static McpSchema.CallToolResult error(String message) {
        return McpSchema.CallToolResult.builder()
                .addTextContent("Error: " + message)
                .isError(true)
                .build();
    }

    private static McpSchema.JsonSchema schema(Map<String, Object> properties) {
        return schema(properties, List.of());
    }

    private static McpSchema.JsonSchema schema(Map<String, Object> properties, List<String> required) {
        return new McpSchema.JsonSchema("object", properties, required, null, null, null);
    }

    private static Map<String, Object> props(Object... kv) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            map.put((String) kv[i], kv[i + 1]);
        }
        return map;
    }

    private static Map<String, Object> prop(String type, String description) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", type);
        m.put("description", description);
        return m;
    }

    private static Map<String, Object> withConnection(Map<String, Object> extraProps) {
        Map<String, Object> all = new LinkedHashMap<>();
        all.put("connection", prop("string", "Optional connection name (uses default connection if omitted; does not switch default)"));
        all.putAll(extraProps);
        return all;
    }

    private static String str(Map<String, Object> args, String key) {
        Object v = args.get(key);
        return v == null ? null : v.toString();
    }

    private static String optStr(Map<String, Object> args, String key) {
        if (args == null) return null;
        Object v = args.get(key);
        if (v == null) return null;
        String s = v.toString().trim();
        return s.isEmpty() ? null : s;
    }

    private static Boolean boolObj(Object o) {
        if (o == null) return null;
        if (o instanceof Boolean b) return b;
        return Boolean.parseBoolean(o.toString());
    }

    private static Integer intObj(Object o) {
        if (o == null) return null;
        if (o instanceof Number n) return n.intValue();
        try {
            return Integer.parseInt(o.toString().trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
