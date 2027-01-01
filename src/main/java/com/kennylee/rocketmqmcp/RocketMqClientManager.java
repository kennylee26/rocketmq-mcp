package com.kennylee.rocketmqmcp;

import org.apache.rocketmq.acl.common.AclClientRPCHook;
import org.apache.rocketmq.acl.common.SessionCredentials;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.RPCHook;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Lazily initializes and caches DefaultMQAdminExt / DefaultMQProducer instances per connection name.
 */
public class RocketMqClientManager implements AutoCloseable {
    private static final long ADMIN_TIMEOUT_MS = 12000L;

    private final Map<String, DefaultMQAdminExt> adminCache = new ConcurrentHashMap<>();
    private final Map<String, DefaultMQProducer> producerCache = new ConcurrentHashMap<>();
    private volatile boolean closed = false;

    public DefaultMQAdminExt getAdmin(ConnectionConfig cfg) {
        if (closed) {
            throw new IllegalStateException("Client manager is closed");
        }
        DefaultMQAdminExt admin = adminCache.get(cfg.name());
        if (admin != null) {
            return admin;
        }
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException("Client manager is closed");
            }
            admin = adminCache.get(cfg.name());
            if (admin != null) {
                return admin;
            }
            DefaultMQAdminExt candidate = createAdmin(cfg);
            try {
                candidate.start();
            } catch (Exception e) {
                try {
                    candidate.shutdown();
                } catch (Exception ignored) {
                    // ignore cleanup failure
                }
                throw new RuntimeException("Failed to start RocketMQ admin client for connection '" + cfg.name()
                        + "' (namesrvAddr=" + cfg.namesrvAddr() + "): " + e.getMessage(), e);
            }
            adminCache.put(cfg.name(), candidate);
            return candidate;
        }
    }

    private DefaultMQAdminExt createAdmin(ConnectionConfig cfg) {
        RPCHook hook = createHook(cfg);
        DefaultMQAdminExt admin = hook != null
                ? new DefaultMQAdminExt(hook, ADMIN_TIMEOUT_MS)
                : new DefaultMQAdminExt(ADMIN_TIMEOUT_MS);
        admin.setNamesrvAddr(cfg.namesrvAddr());
        admin.setInstanceName("rmq-mcp-admin-" + sanitize(cfg.name()) + "-" + Integer.toHexString(System.identityHashCode(admin)));
        // Unique admin group per connection name avoids MQClientManager registerAdminExt collisions.
        admin.setAdminExtGroup("rocketmq_mcp_admin_" + sanitize(cfg.name()));
        admin.setUnitName("rmq-mcp-unit-" + sanitize(cfg.name()));
        admin.setMqClientApiTimeout((int) ADMIN_TIMEOUT_MS);
        return admin;
    }

    private static DefaultMQProducer createProducer(ConnectionConfig cfg) throws MQClientException {
        RPCHook hook = createHook(cfg);
        String group = "rocketmq_mcp_producer_" + sanitize(cfg.name());
        DefaultMQProducer producer = hook != null ? new DefaultMQProducer(group, hook) : new DefaultMQProducer(group);
        producer.setNamesrvAddr(cfg.namesrvAddr());
        producer.setInstanceName("rmq-mcp-producer-" + sanitize(cfg.name()) + "-" + System.nanoTime());
        producer.setUnitName("rmq-mcp-producer-unit-" + sanitize(cfg.name()));
        producer.setMqClientApiTimeout((int) ADMIN_TIMEOUT_MS);
        producer.setSendMsgTimeout((int) ADMIN_TIMEOUT_MS);
        producer.setRetryTimesWhenSendFailed(1);
        producer.setRetryTimesWhenSendAsyncFailed(0);
        producer.start();
        return producer;
    }

    private DefaultMQProducer getProducer(ConnectionConfig cfg) {
        DefaultMQProducer producer = producerCache.get(cfg.name());
        if (producer != null) {
            return producer;
        }
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException("Client manager is closed");
            }
            producer = producerCache.get(cfg.name());
            if (producer != null) {
                return producer;
            }
            try {
                producer = createProducer(cfg);
            } catch (Exception e) {
                throw new RuntimeException("Failed to start RocketMQ producer for connection '" + cfg.name()
                        + "': " + e.getMessage(), e);
            }
            producerCache.put(cfg.name(), producer);
            return producer;
        }
    }

    public SendResult sendMessage(ConnectionConfig cfg, String topic, String body, String tags, String keys) throws Exception {
        DefaultMQProducer producer = getProducer(cfg);
        Message message = (tags != null && !tags.isBlank())
                ? new Message(topic, tags, body.getBytes(java.nio.charset.StandardCharsets.UTF_8))
                : new Message(topic, body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        if (keys != null && !keys.isBlank()) {
            message.setKeys(keys);
        }
        return producer.send(message, ADMIN_TIMEOUT_MS);
    }

    private static RPCHook createHook(ConnectionConfig cfg) {
        if (cfg.hasAcl()) {
            return new AclClientRPCHook(new SessionCredentials(cfg.accessKey(), cfg.secretKey()));
        }
        return null;
    }

    private static String sanitize(String name) {
        return name.replaceAll("[^a-zA-Z0-9_]", "_");
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        for (DefaultMQProducer p : new ArrayList<>(producerCache.values())) {
            try {
                p.shutdown();
            } catch (Exception ignored) {
            }
        }
        producerCache.clear();
        for (DefaultMQAdminExt admin : new ArrayList<>(adminCache.values())) {
            try {
                admin.shutdown();
            } catch (Exception ignored) {
            }
        }
        adminCache.clear();
    }
}
