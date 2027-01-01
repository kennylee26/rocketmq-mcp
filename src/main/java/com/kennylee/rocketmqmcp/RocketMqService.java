package com.kennylee.rocketmqmcp;

import org.apache.rocketmq.client.QueryResult;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.protocol.admin.ConsumeStats;
import org.apache.rocketmq.remoting.protocol.admin.OffsetWrapper;
import org.apache.rocketmq.remoting.protocol.admin.TopicOffset;
import org.apache.rocketmq.remoting.protocol.admin.TopicStatsTable;
import org.apache.rocketmq.remoting.protocol.body.ClusterInfo;
import org.apache.rocketmq.remoting.protocol.body.Connection;
import org.apache.rocketmq.remoting.protocol.body.ConsumerConnection;
import org.apache.rocketmq.remoting.protocol.body.SubscriptionGroupWrapper;
import org.apache.rocketmq.remoting.protocol.body.TopicList;
import org.apache.rocketmq.remoting.protocol.route.BrokerData;
import org.apache.rocketmq.remoting.protocol.route.QueueData;
import org.apache.rocketmq.remoting.protocol.route.TopicRouteData;
import org.apache.rocketmq.remoting.protocol.subscription.SubscriptionGroupConfig;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Implements RocketMQ operations and converts SDK responses into plain Maps/Lists.
 */
public class RocketMqService {
    public static final int DEFAULT_MAX_BODY_BYTES = 4096;
    public static final int MAX_BODY_BYTES_LIMIT = 65536;
    public static final int MAX_QUERY_COUNT_LIMIT = 50;

    private final AppConfig config;
    private final RocketMqClientManager clientManager;

    public RocketMqService(AppConfig config, RocketMqClientManager clientManager) {
        this.config = config;
        this.clientManager = clientManager;
    }

    public List<Map<String, Object>> listConnections() {
        List<Map<String, Object>> list = new ArrayList<>();
        for (ConnectionConfig cfg : config.getConnections().values()) {
            list.add(config.describeConnection(cfg));
        }
        return list;
    }

    public Map<String, Object> useConnection(String connectionName) {
        String name = requireText(connectionName, "connection");
        config.switchDefaultConnection(name);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("defaultConnection", name);
        m.put("message", "Default connection switched to '" + name + "'");
        return m;
    }

    public Map<String, Object> listClusters(String connectionName) throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        DefaultMQAdminExt admin = clientManager.getAdmin(cfg);
        ClusterInfo info = admin.examineBrokerClusterInfo();
        List<Map<String, Object>> brokers = new ArrayList<>();
        Map<String, BrokerData> brokerAddrTable = info.getBrokerAddrTable();
        if (brokerAddrTable != null) {
            List<String> brokerNames = new ArrayList<>(brokerAddrTable.keySet());
            brokerNames.sort(String::compareTo);
            for (String brokerName : brokerNames) {
                BrokerData bd = brokerAddrTable.get(brokerName);
                if (bd == null || bd.getBrokerAddrs() == null) {
                    continue;
                }
                for (var entry : bd.getBrokerAddrs().entrySet()) {
                    Map<String, Object> b = new LinkedHashMap<>();
                    b.put("clusterName", bd.getCluster());
                    b.put("brokerName", bd.getBrokerName());
                    b.put("brokerId", entry.getKey());
                    b.put("role", entry.getKey() == 0L ? "master" : "slave");
                    b.put("addr", entry.getValue());
                    brokers.add(b);
                }
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connection", cfg.name());
        result.put("clusters", info.getClusterAddrTable() == null ? List.of() : info.getClusterAddrTable().entrySet().stream()
                .map(e -> {
                    Map<String, Object> c = new LinkedHashMap<>();
                    c.put("clusterName", e.getKey());
                    c.put("brokerAddrs", e.getValue() == null ? List.of() : new TreeSet<>(e.getValue()));
                    return c;
                }).sorted(Comparator.comparing(m -> String.valueOf(m.get("clusterName")))).toList());
        result.put("brokers", brokers);
        return result;
    }

    public Map<String, Object> listTopics(String connectionName, String keyword, Boolean includeSystem) throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        DefaultMQAdminExt admin = clientManager.getAdmin(cfg);
        TopicList topicList = admin.fetchAllTopicList();
        boolean showSystem = Boolean.TRUE.equals(includeSystem);
        String kw = keyword == null ? null : keyword.trim().toLowerCase();
        List<String> topics = new ArrayList<>();
        if (topicList != null && topicList.getTopicList() != null) {
            for (String t : topicList.getTopicList()) {
                if (!showSystem && isSystemTopic(t)) {
                    continue;
                }
                if (kw != null && !kw.isEmpty() && !t.toLowerCase().contains(kw)) {
                    continue;
                }
                topics.add(t);
            }
        }
        topics.sort(String::compareTo);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connection", cfg.name());
        result.put("count", topics.size());
        result.put("topics", topics);
        return result;
    }

    public static boolean isSystemTopic(String topic) {
        if (topic == null) {
            return false;
        }
        if (topic.startsWith("%RETRY%") || topic.startsWith("%DLQ%")) {
            return true;
        }
        String lower = topic.toLowerCase(java.util.Locale.ROOT);
        if (lower.startsWith("rmq_sys_")) {
            return true;
        }
        return switch (topic) {
            case "TBW102", "benchmark", "BenchmarkTest", "SELF_TEST_TOPIC", "OFFLINE_BENCHMARK", "TRANSFER_BENCHMARK",
                    "RMQ_SYS_TRANS_HALF_TOPIC", "RMQ_SYS_TRANS_OP_HALF_TOPIC", "rmq_sys_wheel_timer",
                    "SCHEDULE_TOPIC_XXXX", "OFFSET_MOVED_EVENT" -> true;
            default -> topic.endsWith("_REPLY_TOPIC") || topic.equals("DefaultCluster");
        };
    }

    public Map<String, Object> getTopicRoute(String connectionName, String topic) throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        DefaultMQAdminExt admin = clientManager.getAdmin(cfg);
        String t = requireText(topic, "topic");
        TopicRouteData route = admin.examineTopicRouteInfo(t);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connection", cfg.name());
        result.put("topic", t);

        List<Map<String, Object>> brokerDatas = new ArrayList<>();
        if (route.getBrokerDatas() != null) {
            for (BrokerData bd : route.getBrokerDatas()) {
                Map<String, Object> b = new LinkedHashMap<>();
                b.put("cluster", bd.getCluster());
                b.put("brokerName", bd.getBrokerName());
                Map<String, String> addrs = new LinkedHashMap<>();
                if (bd.getBrokerAddrs() != null) {
                    bd.getBrokerAddrs().entrySet().stream()
                            .sorted(Map.Entry.comparingByKey())
                            .forEach(en -> addrs.put(String.valueOf(en.getKey()), en.getValue()));
                }
                b.put("brokerAddrs", addrs);
                brokerDatas.add(b);
            }
        }
        List<Map<String, Object>> queueDatas = new ArrayList<>();
        if (route.getQueueDatas() != null) {
            for (QueueData qd : route.getQueueDatas()) {
                Map<String, Object> q = new LinkedHashMap<>();
                q.put("brokerName", qd.getBrokerName());
                q.put("readQueueNums", qd.getReadQueueNums());
                q.put("writeQueueNums", qd.getWriteQueueNums());
                q.put("queueNum", qd.getWriteQueueNums());
                q.put("perm", qd.getPerm());
                q.put("permDesc", describePerm(qd.getPerm()));
                q.put("topicSysFlag", qd.getTopicSysFlag());
                queueDatas.add(q);
            }
        }
        result.put("brokerDatas", brokerDatas);
        result.put("queueDatas", queueDatas);
        result.put("orderTopicConf", route.getOrderTopicConf());
        return result;
    }

    private static String describePerm(int perm) {
        boolean read = (perm & 2) != 0;
        boolean write = (perm & 4) != 0;
        if (read && write) return "READ_WRITE";
        if (read) return "READ";
        if (write) return "WRITE";
        return "DENY";
    }

    public Map<String, Object> getTopicStats(String connectionName, String topic) throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        DefaultMQAdminExt admin = clientManager.getAdmin(cfg);
        String t = requireText(topic, "topic");
        TopicStatsTable stats = admin.examineTopicStats(t);
        List<Map<String, Object>> queues = new ArrayList<>();
        long totalMin = 0;
        long totalMax = 0;
        long maxCapacity = 0;
        long lastTimestamp = 0;
        if (stats != null && stats.getOffsetTable() != null) {
            List<Map.Entry<MessageQueue, TopicOffset>> entries = new ArrayList<>(stats.getOffsetTable().entrySet());
            entries.sort(Comparator
                    .comparing((Map.Entry<MessageQueue, TopicOffset> e) -> e.getKey().getBrokerName())
                    .thenComparing(e -> e.getKey().getQueueId()));
            for (var en : entries) {
                TopicOffset off = en.getValue();
                if (off == null) continue;
                long min = off.getMinOffset();
                long max = off.getMaxOffset();
                long depth = Math.max(0L, max - min);
                totalMin += min;
                totalMax += max;
                maxCapacity += depth;
                lastTimestamp = Math.max(lastTimestamp, off.getLastUpdateTimestamp());
                Map<String, Object> q = new LinkedHashMap<>();
                q.put("brokerName", en.getKey().getBrokerName());
                q.put("queueId", en.getKey().getQueueId());
                q.put("minOffset", min);
                q.put("maxOffset", max);
                q.put("depth", depth);
                q.put("lastTimestamp", off.getLastUpdateTimestamp());
                queues.add(q);
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connection", cfg.name());
        result.put("topic", t);
        result.put("queueCount", queues.size());
        result.put("queues", queues);
        result.put("totalMinOffset", totalMin);
        result.put("totalMaxOffset", totalMax);
        result.put("totalCapacityUsed", maxCapacity);
        result.put("lastTimestamp", lastTimestamp);
        return result;
    }

    public Map<String, Object> listConsumerGroups(String connectionName) throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        DefaultMQAdminExt admin = clientManager.getAdmin(cfg);
        ClusterInfo info = admin.examineBrokerClusterInfo();
        List<String> masterAddrs = new ArrayList<>();
        if (info.getBrokerAddrTable() != null) {
            for (BrokerData bd : info.getBrokerAddrTable().values()) {
                if (bd.getBrokerAddrs() != null && bd.getBrokerAddrs().containsKey(0L)) {
                    masterAddrs.add(bd.getBrokerAddrs().get(0L));
                }
            }
        }
        masterAddrs.sort(String::compareTo);

        Map<String, Map<String, Object>> merged = new LinkedHashMap<>();
        Map<String, String> brokerErrors = new LinkedHashMap<>();
        for (String brokerAddr : masterAddrs) {
            try {
                SubscriptionGroupWrapper wrapper = admin.getAllSubscriptionGroup(brokerAddr, 10000L);
                if (wrapper == null || wrapper.getSubscriptionGroupTable() == null) {
                    continue;
                }
                for (var en : wrapper.getSubscriptionGroupTable().entrySet()) {
                    String group = en.getKey();
                    SubscriptionGroupConfig sc = en.getValue();
                    merged.computeIfAbsent(group, k -> {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("group", k);
                        m.put("brokers", new ArrayList<String>());
                        m.put("consumeEnable", sc != null && sc.isConsumeEnable());
                        m.put("retryQueueNums", sc == null ? null : sc.getRetryQueueNums());
                        m.put("retryMaxTimes", sc == null ? null : sc.getRetryMaxTimes());
                        return m;
                    });
                    @SuppressWarnings("unchecked")
                    List<String> brokers = (List<String>) merged.get(group).get("brokers");
                    if (!brokers.contains(brokerAddr)) {
                        brokers.add(brokerAddr);
                    }
                }
            } catch (Exception e) {
                brokerErrors.put(brokerAddr, rootMessage(e));
            }
        }
        if (merged.isEmpty() && !brokerErrors.isEmpty()) {
            throw new RuntimeException("Failed to query subscription groups from all master brokers: " + brokerErrors);
        }
        List<Map<String, Object>> groups = new ArrayList<>(merged.values());
        groups.sort(Comparator.comparing(m -> String.valueOf(m.get("group"))));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connection", cfg.name());
        result.put("count", groups.size());
        result.put("groups", groups);
        if (!brokerErrors.isEmpty()) {
            result.put("warnings", Map.of("unreachableBrokers", brokerErrors));
        }
        result.put("note", "Subscription groups are fetched per master broker; merged across brokers.");
        return result;
    }

    public Map<String, Object> getConsumerGroupStats(String connectionName, String group, String topic) throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        DefaultMQAdminExt admin = clientManager.getAdmin(cfg);
        String g = requireText(group, "group");
        String t = topic == null || topic.isBlank() ? null : topic.trim();

        ConsumeStats stats;
        if (t != null) {
            stats = admin.examineConsumeStats(g, t);
        } else {
            stats = admin.examineConsumeStats(g);
        }

        List<Map<String, Object>> queues = new ArrayList<>();
        long totalLag = 0L;
        long totalBrokerOffset = 0L;
        long totalConsumerOffset = 0L;
        if (stats != null && stats.getOffsetTable() != null) {
            List<Map.Entry<MessageQueue, OffsetWrapper>> entries = new ArrayList<>(stats.getOffsetTable().entrySet());
            entries.sort(Comparator
                    .comparing((Map.Entry<MessageQueue, OffsetWrapper> e) -> e.getKey().getTopic())
                    .thenComparing(e -> e.getKey().getBrokerName())
                    .thenComparing(e -> e.getKey().getQueueId()));
            for (var en : entries) {
                OffsetWrapper ow = en.getValue();
                if (ow == null) continue;
                long lag = ow.getBrokerOffset() - ow.getConsumerOffset();
                totalLag += lag;
                totalBrokerOffset += ow.getBrokerOffset();
                totalConsumerOffset += ow.getConsumerOffset();
                Map<String, Object> q = new LinkedHashMap<>();
                q.put("topic", en.getKey().getTopic());
                q.put("brokerName", en.getKey().getBrokerName());
                q.put("queueId", en.getKey().getQueueId());
                q.put("brokerOffset", ow.getBrokerOffset());
                q.put("consumerOffset", ow.getConsumerOffset());
                q.put("lag", lag);
                q.put("lastTimestamp", ow.getLastTimestamp());
                queues.add(q);
            }
        }

        OnlineStatus online = checkOnline(admin, g);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connection", cfg.name());
        result.put("group", g);
        result.put("topic", t);
        result.put("online", online.online);
        result.put("consumerCount", online.consumerCount);
        result.put("totalLag", totalLag);
        result.put("totalBrokerOffset", totalBrokerOffset);
        result.put("totalConsumerOffset", totalConsumerOffset);
        result.put("consumeTps", stats != null ? stats.getConsumeTps() : 0.0);
        result.put("queues", queues);
        return result;
    }

    private static OnlineStatus checkOnline(DefaultMQAdminExt admin, String group) {
        try {
            ConsumerConnection cc = admin.examineConsumerConnectionInfo(group);
            int count = (cc != null && cc.getConnectionSet() != null) ? cc.getConnectionSet().size() : 0;
            return new OnlineStatus(count > 0, count);
        } catch (Exception e) {
            return new OnlineStatus(false, 0);
        }
    }

    private static boolean isConsumerOfflineError(Throwable e) {
        Throwable cur = e;
        while (cur != null) {
            if (cur instanceof MQClientException mce && mce.getResponseCode() == 206) {
                return true;
            }
            if (cur instanceof org.apache.rocketmq.client.exception.MQBrokerException mbe && mbe.getResponseCode() == 206) {
                return true;
            }
            String msg = cur.getMessage();
            if (msg != null && (msg.contains("not online") || msg.contains("Not found the consumer group connection")
                    || msg.contains("not found the consumer group"))) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private record OnlineStatus(boolean online, int consumerCount) {
    }

    public Map<String, Object> getConsumerConnections(String connectionName, String group) throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        DefaultMQAdminExt admin = clientManager.getAdmin(cfg);
        String g = requireText(group, "group");
        List<Map<String, Object>> consumers = new ArrayList<>();
        Map<String, Object> subscriptionTopics = new LinkedHashMap<>();
        boolean online = true;
        String note = null;
        try {
            ConsumerConnection cc = admin.examineConsumerConnectionInfo(g);
            if (cc != null && cc.getConnectionSet() != null) {
                List<Connection> conns = new ArrayList<>(cc.getConnectionSet());
                conns.sort(Comparator.comparing(Connection::getClientId));
                for (Connection c : conns) {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("clientId", c.getClientId());
                    m.put("clientAddr", c.getClientAddr());
                    m.put("language", c.getLanguage() == null ? null : c.getLanguage().name());
                    m.put("version", c.getVersion());
                    consumers.add(m);
                }
            }
            if (cc != null && cc.getSubscriptionTable() != null) {
                cc.getSubscriptionTable().entrySet().stream()
                        .sorted(Map.Entry.comparingByKey())
                        .forEach(en -> subscriptionTopics.put(en.getKey(),
                                en.getValue() == null ? null : en.getValue().getSubString()));
            }
            online = !consumers.isEmpty();
        } catch (Exception e) {
            if (!isConsumerOfflineError(e)) {
                throw e;
            }
            online = false;
            note = "Consumer group is offline or has no active connections: " + rootMessage(e);
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connection", cfg.name());
        result.put("group", g);
        result.put("online", online);
        result.put("consumerCount", consumers.size());
        result.put("consumers", consumers);
        result.put("subscriptions", subscriptionTopics);
        if (note != null) {
            result.put("note", note);
        }
        return result;
    }

    public Map<String, Object> queryMessages(String connectionName, String topic, String key, String msgId,
                                            Object startTime, Object endTime, Integer maxCount, Integer maxBodyBytes)
            throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        DefaultMQAdminExt admin = clientManager.getAdmin(cfg);
        String t = topic == null || topic.isBlank() ? null : topic.trim();

        List<MessageExt> messages = new ArrayList<>();
        if (msgId != null && !msgId.isBlank()) {
            MessageExt msg = queryByMsgId(admin, t, msgId.trim());
            if (msg != null) {
                messages.add(msg);
            }
        } else {
            if (t == null) {
                throw new IllegalArgumentException("Parameter 'topic' is required when 'msgId' is not provided");
            }
            String k = key == null ? "" : key.trim();
            long end = parseTimestamp(endTime, System.currentTimeMillis());
            long start = parseTimestamp(startTime, end - 30 * 60 * 1000L);
            if (start > end) {
                throw new IllegalArgumentException("startTime must be <= endTime");
            }
            int count = maxCount == null ? 10 : Math.max(1, Math.min(MAX_QUERY_COUNT_LIMIT, maxCount));
            QueryResult qr = admin.queryMessage(t, k, count, start, end);
            if (qr != null && qr.getMessageList() != null) {
                messages.addAll(qr.getMessageList());
            }
        }
        return buildMessageListResult(cfg.name(), t, msgId, key, maxBodyBytes, messages);
    }

    public Map<String, Object> getMessageDetail(String connectionName, String topic, String msgId, Integer maxBodyBytes)
            throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        DefaultMQAdminExt admin = clientManager.getAdmin(cfg);
        String id = requireText(msgId, "msgId");
        String t = topic == null || topic.isBlank() ? null : topic.trim();
        MessageExt msg = queryByMsgId(admin, t, id);
        List<MessageExt> list = msg != null ? List.of(msg) : List.of();
        return buildMessageListResult(cfg.name(), t, id, null, maxBodyBytes, list);
    }

    private MessageExt queryByMsgId(DefaultMQAdminExt admin, String topic, String id) throws Exception {
        if (topic != null) {
            return admin.viewMessage(topic, id);
        }
        // RocketMQ index queries require a non-null topic. When topic is omitted, probe non-system topics.
        TopicList topicList = admin.fetchAllTopicList();
        List<String> candidates = new ArrayList<>();
        if (topicList != null && topicList.getTopicList() != null) {
            for (String t : topicList.getTopicList()) {
                if (!isSystemTopic(t)) {
                    candidates.add(t);
                }
            }
        }
        Collections.sort(candidates);
        int probed = 0;
        for (String t : candidates) {
            if (probed++ >= 50) {
                break;
            }
            try {
                MessageExt msg = admin.viewMessage(t, id);
                if (msg != null) {
                    return msg;
                }
            } catch (Exception ignored) {
                // Not found in this topic; continue.
            }
        }
        return null;
    }

    private Map<String, Object> buildMessageListResult(String connName, String topic, String msgId, String key,
                                                      Integer maxBodyBytes, List<MessageExt> messages) {
        int limit = maxBodyBytes == null ? DEFAULT_MAX_BODY_BYTES : Math.max(64, Math.min(MAX_BODY_BYTES_LIMIT, maxBodyBytes));
        List<Map<String, Object>> items = new ArrayList<>();
        for (MessageExt m : messages) {
            items.add(toMessageMap(m, limit));
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connection", connName);
        result.put("topic", topic);
        if (msgId != null) result.put("msgId", msgId);
        if (key != null) result.put("key", key);
        result.put("count", items.size());
        result.put("messages", items);
        return result;
    }

    public static Map<String, Object> toMessageMap(MessageExt m, int maxBodyBytes) {
        byte[] body = m.getBody() == null ? new byte[0] : m.getBody();
        int previewLen = Math.min(body.length, maxBodyBytes);
        String preview = new String(body, 0, previewLen, StandardCharsets.UTF_8);
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("msgId", m.getMsgId());
        map.put("topic", m.getTopic());
        map.put("bornTimestamp", m.getBornTimestamp());
        map.put("storeTimestamp", m.getStoreTimestamp());
        map.put("brokerName", m.getBrokerName());
        map.put("queueId", m.getQueueId());
        map.put("queueOffset", m.getQueueOffset());
        map.put("keys", m.getKeys());
        map.put("tags", m.getTags());
        map.put("bodySizeBytes", body.length);
        map.put("bodyPreview", preview);
        map.put("bodyTruncated", body.length > previewLen);
        map.put("properties", safeUserProperties(m));
        return map;
    }

    private static Map<String, String> safeUserProperties(MessageExt m) {
        Map<String, String> props = new LinkedHashMap<>();
        try {
            Map<String, String> sysProps = m.getProperties();
            if (sysProps != null) {
                sysProps.forEach((k, v) -> {
                    if (!k.startsWith("__") && k.length() < 64) {
                        props.put(k, v);
                    }
                });
            }
        } catch (Exception ignored) {
        }
        return props;
    }

    public Map<String, Object> sendMessage(String connectionName, String topic, String body, String tags, String keys)
            throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        ensureWritable(cfg, "send_message");
        String t = requireText(topic, "topic");
        String b = body == null ? "" : body;
        var sendResult = clientManager.sendMessage(cfg, t, b, tags, keys);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connection", cfg.name());
        result.put("sendStatus", sendResult.getSendStatus() == null ? null : sendResult.getSendStatus().name());
        result.put("msgId", sendResult.getMsgId());
        result.put("offsetMsgId", sendResult.getOffsetMsgId());
        result.put("queueOffset", sendResult.getQueueOffset());
        result.put("messageQueue", sendResult.getMessageQueue() == null ? null : Map.of(
                "topic", sendResult.getMessageQueue().getTopic(),
                "brokerName", sendResult.getMessageQueue().getBrokerName(),
                "queueId", sendResult.getMessageQueue().getQueueId()));
        return result;
    }

    public Map<String, Object> resetConsumerOffset(String connectionName, String group, String topic, Object resetTimestamp)
            throws Exception {
        ConnectionConfig cfg = resolve(connectionName);
        ensureWritable(cfg, "reset_consumer_offset");
        String g = requireText(group, "group");
        String t = requireText(topic, "topic");
        long ts = parseTimestamp(resetTimestamp, System.currentTimeMillis());
        DefaultMQAdminExt admin = clientManager.getAdmin(cfg);
        Map<MessageQueue, Long> reset = admin.resetOffsetByTimestamp(g, t, ts, false);
        List<Map<String, Object>> offsets = new ArrayList<>();
        if (reset != null) {
            reset.entrySet().stream()
                    .sorted(Comparator
                            .comparing((Map.Entry<MessageQueue, Long> e) -> e.getKey().getBrokerName())
                            .thenComparing(e -> e.getKey().getQueueId()))
                    .forEach(en -> {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("brokerName", en.getKey().getBrokerName());
                        m.put("queueId", en.getKey().getQueueId());
                        m.put("newOffset", en.getValue());
                        returnOffsetsAdd(offsets, m);
                    });
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connection", cfg.name());
        result.put("group", g);
        result.put("topic", t);
        result.put("resetTimestamp", ts);
        result.put("resetTimestampIso", Instant.ofEpochMilli(ts).toString());
        result.put("offsets", offsets);
        return result;
    }

    private static void returnOffsetsAdd(List<Map<String, Object>> offsets, Map<String, Object> m) {
        offsets.add(m);
    }

    public static void ensureWritable(ConnectionConfig cfg, String toolName) {
        if (cfg.readOnly()) {
            throw new ReadOnlyViolationException(toolName + " is not allowed: connection '" + cfg.name()
                    + "' is read-only (readOnly=true)");
        }
    }

    public static class ReadOnlyViolationException extends RuntimeException {
        public ReadOnlyViolationException(String message) {
            super(message);
        }
    }

    public static long parseTimestamp(Object value, long defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Number n) {
            return n.longValue();
        }
        String s = value.toString().trim();
        if (s.isEmpty()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException ignored) {
        }
        try {
            return Instant.parse(s).toEpochMilli();
        } catch (DateTimeParseException ignored) {
        }
        try {
            return OffsetDateTime.parse(s).toInstant().toEpochMilli();
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Invalid timestamp '" + s + "': expected epoch milliseconds or ISO-8601 string");
        }
    }

    public static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Parameter '" + name + "' is required");
        }
        return value.trim();
    }

    private ConnectionConfig resolve(String connectionName) {
        return config.resolveConnection(connectionName);
    }

    public static String rootMessage(Throwable e) {
        StringBuilder sb = new StringBuilder();
        Throwable cur = e;
        int depth = 0;
        while (cur != null && depth < 5) {
            if (depth > 0) sb.append(" -> ");
            String msg = cur.getMessage();
            if (cur instanceof MQClientException mce && mce.getErrorMessage() != null) {
                msg = "MQClientException(code=" + mce.getResponseCode() + "): " + mce.getErrorMessage();
            }
            sb.append(cur.getClass().getSimpleName());
            if (msg != null && !msg.isBlank() && !msg.equals(cur.getClass().getSimpleName())) {
                sb.append(": ").append(msg);
            }
            cur = cur.getCause();
            depth++;
        }
        return sb.toString();
    }
}
