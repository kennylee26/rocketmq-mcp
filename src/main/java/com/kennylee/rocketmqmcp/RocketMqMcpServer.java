package com.kennylee.rocketmqmcp;

import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider;
import io.modelcontextprotocol.spec.McpSchema;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;

public class RocketMqMcpServer {
    public static final String SERVER_NAME = "rocketmq-mcp";
    public static final String SERVER_VERSION = "0.1.0";

    public static void main(String[] args) throws Exception {
        configureRocketMqLogging();
        AppConfig config = AppConfig.fromEnv();
        RocketMqClientManager clientManager = new RocketMqClientManager();
        RocketMqService service = new RocketMqService(config, clientManager);
        RocketMqTools tools = new RocketMqTools(config, service);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                clientManager.close();
            } catch (Exception ignored) {
            }
        }));

        // Prevent SLF4J / logback from touching stdout after transport starts.
        McpJsonMapper jsonMapper = McpJsonDefaults.getMapper();
        StdioServerTransportProvider transportProvider = new StdioServerTransportProvider(jsonMapper);

        McpSyncServer server = McpServer.sync(transportProvider)
                .serverInfo(SERVER_NAME, SERVER_VERSION)
                .instructions("Multi-connection RocketMQ MCP server. All business tools accept an optional 'connection' parameter. "
                        + "Read-only connections reject send_message and reset_consumer_offset.")
                .capabilities(McpSchema.ServerCapabilities.builder().tools(true).build())
                .requestTimeout(Duration.ofSeconds(60))
                .tools(tools.buildTools())
                .build();

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                server.closeGracefully();
            } catch (Exception ignored) {
            }
            latch.countDown();
        }));
        latch.await();
    }

    static void configureRocketMqLogging() {
        // RocketMQ client remoting logs go to shaded logback (rmq.logback.configurationFile),
        // whose bundled rmq.logback.xml appends to STDOUT and breaks the MCP stdio protocol.
        System.setProperty("rmq.logback.configurationFile",
                RocketMqMcpServer.class.getResource("/rmq-mcp-logback.xml").toExternalForm());
        System.setProperty("rocketmq.client.logUseSlf4j", "false");
        System.setProperty("logback.configurationFile", "rmq-mcp-logback.xml");
    }
}
