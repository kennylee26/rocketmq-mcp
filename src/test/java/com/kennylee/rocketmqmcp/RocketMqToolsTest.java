package com.kennylee.rocketmqmcp;

import io.modelcontextprotocol.spec.McpSchema;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RocketMqToolsTest {

    private RocketMqTools newTools(Map<String, String> env) {
        AppConfig config = AppConfig.fromEnv(env);
        return new RocketMqTools(config, new RocketMqService(config, new RocketMqClientManager()));
    }

    @Test
    void listConnectionsAndUseConnectionSwitchDefault() {
        // given
        RocketMqTools tools = newTools(Map.of("ROCKETMQ_CONNECTIONS",
                "{\"dev\":{\"namesrvAddr\":\"dev:9876\",\"readOnly\":false},"
                        + "\"prod\":{\"namesrvAddr\":\"prod:9876\",\"readOnly\":true,\"accessKey\":\"a\",\"secretKey\":\"b\"}}"));

        // when
        McpSchema.CallToolResult list = tools.callTool("list_connections", Map.of());
        McpSchema.CallToolResult switched = tools.callTool("use_connection", Map.of("connection", "prod"));
        McpSchema.CallToolResult bad = tools.callTool("use_connection", Map.of("connection", "unknown"));

        // then
        assertEquals(Boolean.FALSE, list.isError());
        String json = textOf(list);
        assertTrue(json.contains("dev"));
        assertTrue(json.contains("prod"));
        assertTrue(json.contains("\"hasAcl\" : true") || json.contains("\"hasAcl\":true"));
        assertFalse(json.contains("\"secretKey\""));
        assertFalse(switched.isError());
        assertEquals(Boolean.TRUE, bad.isError());
        assertTrue(textOf(bad).contains("unknown"));
    }

    @Test
    void readOnlyConnectionsRejectWriteToolsWithReadOnlyMessage() {
        // given
        RocketMqTools tools = newTools(Map.of("ROCKETMQ_CONNECTIONS",
                "{\"dev\":{\"namesrvAddr\":\"dev:9876\",\"readOnly\":false},"
                        + "\"prod\":{\"namesrvAddr\":\"prod:9876\",\"readOnly\":true}}",
                "ROCKETMQ_DEFAULT_CONNECTION", "prod"));

        // when & then
        for (String tool : List.of("send_message", "reset_consumer_offset")) {
            McpSchema.CallToolResult res = tools.callTool(tool, Map.of(
                    "topic", "T1", "body", "hello", "group", "G1"));
            assertEquals(Boolean.TRUE, res.isError(), tool + " must be rejected on read-only");
            assertTrue(textOf(res).contains("read-only"), textOf(res));
            assertTrue(textOf(res).contains("prod"), textOf(res));

            tools.callTool("use_connection", Map.of("connection", "dev"));
            McpSchema.CallToolResult explicitProd = tools.callTool(tool, Map.of(
                    "connection", "prod", "topic", "T1", "body", "hello", "group", "G1"));
            assertEquals(Boolean.TRUE, explicitProd.isError());
            assertTrue(textOf(explicitProd).contains("read-only"));
            assertTrue(textOf(explicitProd).contains("prod"));

            tools.callTool("use_connection", Map.of("connection", "prod"));
        }
    }

    @Test
    void everyToolSchemaIncludesOptionalConnectionAndErrorsDoNotThrow() {
        // given
        RocketMqTools tools = newTools(Map.of("ROCKETMQ_NAMESRV_ADDR", "localhost:9876"));

        // when
        var specs = tools.buildTools();

        // then
        assertEquals(13, specs.size());
        for (var spec : specs) {
            String name = spec.tool().name();
            assertEquals(name.toLowerCase(), name);
            var schema = spec.tool().inputSchema();
            assertTrue(schema.properties().containsKey("connection"), name + " missing connection property");
            if (!name.equals("use_connection")) {
                assertFalse(schema.required() != null && schema.required().contains("connection"),
                        name + " must not require connection");
            }
        }

        McpSchema.CallToolResult unknownConn = tools.callTool("list_topics", Map.of("connection", "does-not-exist"));
        assertEquals(Boolean.TRUE, unknownConn.isError());
        assertTrue(textOf(unknownConn).contains("does-not-exist"));

        McpSchema.CallToolResult badTs = tools.callTool("query_messages", Map.of("topic", "T", "startTime", "garbage"));
        assertEquals(Boolean.TRUE, badTs.isError());
    }

    @Test
    void timestampAndSystemTopicHelpers() {
        // given
        long now = 1700000000000L;

        // when & then
        assertEquals(now, RocketMqService.parseTimestamp(String.valueOf(now), 1));
        assertEquals(now, RocketMqService.parseTimestamp("2023-11-14T22:13:20Z", 1));
        assertEquals(123L, RocketMqService.parseTimestamp(null, 123L));
        assertTrue(RocketMqService.isSystemTopic("%RETRY%gid_x"));
        assertTrue(RocketMqService.isSystemTopic("%DLQ%gid_x"));
        assertTrue(RocketMqService.isSystemTopic("TBW102"));
        assertFalse(RocketMqService.isSystemTopic("order_created"));
    }

    private static String textOf(McpSchema.CallToolResult result) {
        StringBuilder sb = new StringBuilder();
        for (var c : result.content()) {
            if (c instanceof McpSchema.TextContent tc) {
                sb.append(tc.text());
            }
        }
        return sb.toString();
    }
}
