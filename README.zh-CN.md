# GroveMQ Lab

<p align="right">
  <a href="README.md">English</a> · <a href="README.zh-CN.md">简体中文</a>
</p>

GroveMQ Lab 是一个面向研发与测试的 MQTT 测试台：在浏览器里连接 Broker、发布/订阅消息、抓包，并用双客户端执行真实的 QoS 端到端断言。

## 特性

- **连接管理**：多套 Broker 配置（WebSocket / WSS）、MQTT 3.1.1 / 5.0、认证、TLS 地址、遗嘱消息、会话属性，配置保存在浏览器本地。
- **消息发布**：Topic、QoS 0/1/2、Retain、文本/JSON/Hex Payload、MQTT 5 属性（Message Expiry、Payload Format、Response Topic、Correlation Data、User Properties），支持连续发布。
- **订阅与消息流**：Topic Filter、QoS、No Local / Retain As Published / Retain Handling、共享订阅组（`g1` → `$share/g1/<topic>`），实时消息流与详情（Payload、Hex、属性）。
- **QoS 保障测试**：发布端与订阅端可以使用不同连接（不同 Broker 节点）。内置 QoS 0 / QoS 1 / QoS 2 / QoS 降级 / 断线重连重传 / 顺序与重复检测，统计丢失、重复、乱序、平均延迟、P99，并生成断言结果。
- **报文追踪**：基于 MQTT.js 的 `packetsend` / `packetreceive` 事件捕获 CONNECT、CONNACK、PUBLISH、PUBACK、PUBREC、PUBREL、PUBCOMP、SUBSCRIBE、SUBACK 等报文。
- **集群路由测试**：选择发布端与订阅端在不同节点，复用 QoS 引擎验证跨节点送达率与延迟。
- **测试报告**：运行记录、断言明细、JSON 导出；全部数据保存在浏览器 localStorage，不上传服务器。

## 快速开始

### 1. 启用 GroveMQ 的 WebSocket 网关

浏览器无法直接使用 MQTT TCP 端口，需要通过 MQTT over WebSocket 连接。在 GroveMQ 的 `config.yaml` 中设置：

```yaml
broker:
  websocket_port: ":8083"   # 任意可用端口，留空则网关关闭
```

重启 Broker 后，客户端连接地址为 `ws://<host>:8083/mqtt`（WSS 同理使用 `wss://`）。

> 仓库 `config.yaml` 中的 `test/test` 等账号是演示凭据，请勿在公网使用。

### 2. 启动测试台

本项目是零构建静态站点，任意静态服务器都可以：

```bash
cd groemq-lab
python3 -m http.server 8080
```

浏览器打开 <http://localhost:8080>。也可以直接双击 `index.html`（MQTT.js 已内置在 `vendor/` 中，无外部 CDN 依赖）。

### 3. 第一次运行

1. 进入「连接管理」，确认默认连接 `ws://localhost:8083/mqtt` 的主机、端口、账号是否正确，点击「测试连接」。
2. 进入「订阅与消息流」，添加订阅如 `lab/#`。
3. 进入「消息发布」，向 `lab/test` 发布一条消息，确认消息流出现记录。
4. 进入「QoS 保障测试」，选择场景后点击「运行测试」；结果区的统计、握手时间线与断言均来自真实报文与消息。

## QoS 测试语义

| 场景 | 发布 QoS | 订阅 QoS | 主要断言 |
| --- | --- | --- | --- |
| QoS 0 最多一次 | 0 | 0 | 无重复、接收数不超过发送数、报文合法 |
| QoS 1 至少一次 | 1 | 1 | 无业务消息丢失、PUBACK 链路存在、重复副本带 DUP 标记 |
| QoS 2 恰好一次 | 2 | 2 | 无丢失、无重复、PUBREC/PUBREL/PUBCOMP 完整、顺序一致 |
| QoS 降级 | 2 | 1 | 有效 QoS = 1、无丢失、无重复 |
| 断线重连重传 | 1 | 1（持久会话） | Session Present = true、重连后业务消息完整 |
| 顺序与重复检测 | 1 | 1 | 无乱序、无丢失、无重复 |

测试主题会自动附加运行 ID（`lab/qos/test/<runId>`），避免不同运行之间串消息。每条消息载荷携带 `seq` 与 `sentAt`，用于计算丢失、重复、乱序与端到端延迟。握手时间线来自发布端连接的真实抓包时间戳。

## 目录结构

```
grovemq-lab/
├── index.html          # 单页应用入口
├── css/styles.css      # 样式
├── js/
│   ├── utils.js        # 事件总线、存储、格式化、抽屉与提示
│   ├── connections.js  # 连接配置与 MQTT 客户端生命周期
│   ├── publisher.js    # 发布逻辑与 MQTT 5 属性
│   ├── subscriber.js   # 订阅、消息流、消息详情
│   ├── trace.js        # 报文捕获与详情
│   ├── scenarios.js    # 预置场景定义
│   ├── qos-lab.js      # QoS 端到端测试引擎与断言
│   ├── reports.js      # 运行记录与导出
│   ├── cluster.js      # 跨节点路由测试
│   └── app.js          # 导航与模块初始化
└── vendor/mqtt.min.js  # MQTT.js 浏览器版本（v5.10.4）
```

## 已知限制

- 浏览器端只能使用 MQTT over WebSocket；若 Broker 未开启 `websocket_port`，需要先开启或在其前面挂 WebSocket 网关。
- 连接配置、消息样例、运行报告保存在当前浏览器 localStorage；清理浏览器数据会一并删除。
- 当前版本提供预置场景库，自定义用例编辑尚未实现。
- QoS 1/2 的语义由真实消息集合与抓包报文共同判定；若 Broker 未返回预期的确认报文，对应断言会失败并提示。

## License

Apache-2.0，与 GroveMQ 主仓库保持一致。
