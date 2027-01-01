# rocketmq-mcp

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)
[![MCP](https://img.shields.io/badge/MCP-Compatible-blue.svg)](https://modelcontextprotocol.io/)
[![Docker Image](https://img.shields.io/badge/ACR-registry.cn--shenzhen.aliyuncs.com-orange.svg)](https://cr.console.aliyun.com/)

基于 Java 21 与 MCP Java SDK 自建的 Apache RocketMQ MCP Server：多命名集群连接、按 `connection` 参数寻址、每连接 `readOnly` 保护，支持 topic/路由/堆积 lag/消费组与消息查询，以及 ACL 认证。

## 相关项目

- [docker-mcp](https://gitee.com/kennylee/docker-mcp)：本项目的 Docker 镜像构建与发布（阿里云 ACR，含 `latest` 与固定版本 tag）。
- 其它多连接 MCP：MySQL、MongoDB、Redis、Nacos、Elasticsearch、PostgreSQL、Kafka、GitLab、Nexus 等，见 [docker-mcp 镜像索引](https://gitee.com/kennylee/docker-mcp/blob/main/IMAGES.md)。

---

自建的多连接 RocketMQ MCP Server（非上游 fork），基于 **Java 21 + Maven** 构建，底层使用 Apache RocketMQ 官方管理客户端 `rocketmq-tools` 与 MCP Java SDK，提供连接隔离、按连接只读保护、消费堆积（lag）查看、只读消息查询与测试消息发送能力。

## 功能特性

- **多连接管理**：通过环境变量配置任意多个 RocketMQ 集群连接，支持 `use_connection` 切换默认连接，也支持在调用业务工具时显式传入 `connection` 参数（不修改全局默认连接）。
- **只读保护**：每个连接可独立设置 `readOnly`（默认 `true`）。只读连接调用 `send_message` 或 `reset_consumer_offset` 会直接返回 `isError: true`，错误消息包含 `read-only` 与连接名。
- **ACL 支持**：连接配置了 `accessKey` 与 `secretKey` 时，自动启用 `AclClientRPCHook`（AK/SK 签名鉴权）。
- **凭证脱敏**：`list_connections` 只返回 `hasAcl` 布尔值，绝不输出 `secretKey` 或 `accessKey`。
- **连接复用**：每个连接的 `DefaultMQAdminExt` 和 `DefaultMQProducer` 均惰性初始化并缓存复用，避免每次工具调用重新建连；JVM 退出时自动清理。
- **只读消息查询**：`query_messages` 与 `get_message_detail` 通过 `queryMessage` / `viewMessage` 查询消息，**不使用 Push Consumer 订阅消费，绝不改变任何消费组位点**。

## 配置说明

### 1. 多连接 JSON 配置（推荐）

通过环境变量 `ROCKETMQ_CONNECTIONS` 传入 JSON 对象：

```json
{
  "dev": {
    "namesrvAddr": "rmq-dev:9876",
    "readOnly": false
  },
  "prod": {
    "namesrvAddr": "rmq-prod:9876",
    "readOnly": true,
    "accessKey": "<your-access-key>",
    "secretKey": "<your-secret-key>"
  }
}
```

- 可选环境变量 `ROCKETMQ_DEFAULT_CONNECTION`：指定默认连接名。未指定时优先取名为 `default` 的连接，否则取 JSON 中第一个连接。
- 每个连接支持字段：
  - `namesrvAddr`（必填，string）：NameServer 地址（remoting 端口，默认 `9876`）。多个地址可用分号分隔。
  - `readOnly`（可选，boolean，默认 `true`）：是否只读。
  - `accessKey` / `secretKey`（可选，string）：ACL 凭证；两者都非空时启用 ACL。

### 2. 配置文件方式

环境变量 `ROCKETMQ_CONFIG` 指向挂载到容器内的 JSON 文件路径。文件内容既可以是上面的连接 Map，也可以是：

```json
{
  "defaultConnection": "dev",
  "connections": {
    "dev": { "namesrvAddr": "rmq-dev:9876", "readOnly": false },
    "prod": { "namesrvAddr": "rmq-prod:9876", "readOnly": true }
  }
}
```

若同时设置了 `ROCKETMQ_DEFAULT_CONNECTION`，优先使用环境变量的值。`ROCKETMQ_CONNECTIONS` 优先级高于 `ROCKETMQ_CONFIG`。

### 3. 单连接回退

未配置 `ROCKETMQ_CONNECTIONS` 和 `ROCKETMQ_CONFIG` 时，回退读取单连接环境变量并生成名为 `default` 的连接：

| 环境变量 | 说明 | 默认值 |
|---|---|---|
| `ROCKETMQ_NAMESRV_ADDR`（兼容 `NAMESRV_ADDR`） | NameServer 地址 | 无（都不配置则启动报错） |
| `ROCKETMQ_READ_ONLY` | 是否只读 | `true` |
| `ROCKETMQ_ACCESS_KEY` / `ROCKETMQ_SECRET_KEY` | ACL 凭证 | 无 |

## 工具列表

除 `use_connection`（其 `connection` 参数用于指定要切换到的目标连接）外，所有业务工具的参数中均包含可选 `connection`（string）：显式传入时作用于该连接，但不改变默认连接。

| 工具名 | 参数（除 `connection` 外） | 说明 |
|---|---|---|
| `list_connections` | 无 | 返回所有连接：`name`、`namesrvAddr`、`readOnly`、`hasAcl`、`isDefault` |
| `use_connection` | `connection`（必填） | 切换默认连接 |
| `list_clusters` | 无 | 返回集群与 broker 列表（`clusterName`、`brokerName`、`brokerId`（0=master）、`role`、`addr`） |
| `list_topics` | `keyword`（可选）、`includeSystem`（可选，默认 `false`） | 列出 topic，默认过滤 `%RETRY%`、`%DLQ%`、`TBW102`、`RMQ_SYS_*` 等系统 topic |
| `get_topic_route` | `topic`（必填） | 返回 `brokerDatas` 与 `queueDatas`（含 `queueNum`、`perm`、`permDesc`） |
| `get_topic_stats` | `topic`（必填） | 返回各队列 `minOffset`/`maxOffset`/`depth`/`lastTimestamp` 与汇总指标 |
| `list_consumer_groups` | 无 | 遍历各 master broker 调用 `getAllSubscriptionGroup` 合并返回订阅组列表（含所在 broker、重试配置） |
| `get_consumer_group_stats` | `group`（必填）、`topic`（可选） | 返回各队列 `brokerOffset`、`consumerOffset`、`lag`（`brokerOffset - consumerOffset`）、`totalLag` 与消费者在线状态 `online`/`consumerCount` |
| `get_consumer_connections` | `group`（必填） | 返回在线消费者的 `clientId`、`clientAddr`、`language` 及订阅关系；离线时 `online=false` |
| `query_messages` | `topic`、`key`（可选）、`msgId`（可选）、`startTime`、`endTime`、`maxCount`（默认 10，上限 50）、`maxBodyBytes`（默认 4096） | 按 `topic + key + 时间范围` 查询消息；若传 `msgId` 则直接按消息 ID 查询。`startTime`/`endTime` 支持 epoch 毫秒或 ISO-8601 字符串，默认最近 30 分钟。正文 UTF-8 解码为 `bodyPreview`，超长截断并标记 `bodyTruncated` |
| `get_message_detail` | `msgId`（必填）、`topic`（可选）、`maxBodyBytes`（可选） | 通过 `viewMessage` 按 `msgId`（消息 ID 或 unique key）查询单条消息详情；强烈建议传入 `topic`（不传时按非系统 topic 顺序探测，最多尝试前 50 个非系统 topic） |
| `send_message` | `topic`（必填）、`body`（必填）、`tags`（可选）、`keys`（可选） | **写工具**：使用 `DefaultMQProducer` 发送测试消息，仅 `readOnly: false` 连接允许 |
| `reset_consumer_offset` | `group`（必填）、`topic`（必填）、`resetTimestamp`（可选，默认当前时间） | **高危写工具**：重置消费组位点，仅 `readOnly: false` 连接允许 |

## Docker 构建与运行

构建上下文为本目录（`rocketmq-mcp/`）：

```bash
docker build -t docker-mcp-local-test/rocketmq-mcp:local rocketmq-mcp
```

使用 stdio 方式接入 MCP 客户端（与 RocketMQ 集群在同一个 Docker 网络中）：

```bash
docker run -i --rm --network <rocketmq-network> \
  -e ROCKETMQ_DEFAULT_CONNECTION=dev \
  -e ROCKETMQ_CONNECTIONS='{"dev":{"namesrvAddr":"rmq-broker-ns:9876","readOnly":false},"prod":{"namesrvAddr":"rmq-prod-ns:9876","readOnly":true}}' \
  docker-mcp-local-test/rocketmq-mcp:local
```

MCP 客户端 JSON 配置示例：

```json
{
  "mcpServers": {
    "rocketmq": {
      "command": "docker",
      "args": [
        "run", "-i", "--rm",
        "--network", "<rocketmq-network>",
        "-e", "ROCKETMQ_CONNECTIONS",
        "-e", "ROCKETMQ_DEFAULT_CONNECTION",
        "registry.cn-shenzhen.aliyuncs.com/kennylee/rocketmq-mcp:latest"
      ],
      "env": {
        "ROCKETMQ_DEFAULT_CONNECTION": "dev",
        "ROCKETMQ_CONNECTIONS": "{\"dev\":{\"namesrvAddr\":\"rmq-dev:9876\",\"readOnly\":false},\"prod\":{\"namesrvAddr\":\"rmq-prod:9876\",\"readOnly\":true,\"accessKey\":\"<your-access-key>\",\"secretKey\":\"<your-secret-key>\"}}"
      }
    }
  }
}
```

## 兼容性与限制说明

1. **协议与端口**：本服务使用 `rocketmq-tools` / `rocketmq-client`（版本 `5.3.2`）的 **remoting 协议**，连接的是 **NameServer 9876 端口**（以及 broker 的 remoting 端口，默认 `10911`）。兼容 RocketMQ **4.x 与 5.x 标准 Broker**（5.x 开启 remoting 的 broker / standalone 模式）。
2. **不适用 5.x Proxy 独立 gRPC 端口**：RocketMQ 5.x 独立 Proxy 对外暴露的默认 `8081` 是 **gRPC 协议端口**，本客户端不使用 gRPC 协议连接 8081。如果通过 Proxy 接入，请确保连接的是开启 remoting 协议的端口，或直接连接 NameServer + Broker remoting 端口。
3. **容器网络可达性**：客户端从 NameServer 获取到的是 Broker 向 NameServer 注册的地址（`brokerIP1`）。请确保 `brokerIP1` 对运行 `rocketmq-mcp` 容器的网络可达（例如使用容器名或同网段 IP，不要用 Broker 容器内的 `127.0.0.1`）。
4. **按 key / msgId 查询语义**：`query_messages` 的 `key` 走 RocketMQ 服务端消息索引（message key / unique key 索引），不是模糊正文搜索；查询不到时返回空列表。RocketMQ 索引查询要求非空 `topic`，因此按 `msgId` 查询时建议显式传 `topic`；省略时工具会探测前 50 个非系统 topic。返回结果中的 `msgId` 字段与 Broker 侧 `viewMessage` 可识别的消息 ID（unique key）一致。
5. **`list_consumer_groups` 范围**：RocketMQ 没有全局订阅组 NameServer 接口，工具从 `examineBrokerClusterInfo` 获取所有 master broker 地址后逐个查询并合并；个别 broker 不可达时结果中附带 `warnings.unreachableBrokers`。
6. **重置位点注意**：`reset_consumer_offset` 底层调用 `resetOffsetByTimestamp`，若消费组当前在线，RocketMQ Broker 侧可能拒绝或要求消费端重启生效，属于 Broker 自身行为。
7. **错误隔离**：不可达连接或错误的 `connection` 参数只会在当次工具调用返回 `isError: true` 的友好错误文本，不会影响 MCP Server 进程或其它正常连接的调用。

---

## License

[MIT](./LICENSE) © Kenny小狼

欢迎提交 Issue 与 Pull Request，共同完善多环境、只读安全的 MCP 工具生态。
