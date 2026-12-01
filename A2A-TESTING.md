# A2A over MQTT 测试指南

> 本文回答一个问题：**GroveMQ 的 A2A 能力到底怎么测。**
> 结论先给：分五层测，从「进程内契约」到「真实集群专项」再到「可观测性」，每层都有现成命令，不需要自己搭脚手架。

---

## 0. 前置条件：把 A2A 打开

A2A 默认关闭，且**只在启动时读取配置**（改了要重启，SIGHUP 不生效）。在节点的 `config.yaml` 里加：

```yaml
broker:
  a2a_registry:
    enabled: true
    validate_schema: strict      # strict | loose
    max_card_size: 65536
    registration_rate_limit: 10  # 每 agent 每分钟；0 = 不限
    binding_url: mqtt://localhost:1883
  a2a_gateway:
    enabled: true
    mqtt_broker_url: mqtt://127.0.0.1:1883
    timeout_seconds: 5
```

启动日志里必须能看到这三行，否则后面全是白测：

```
[A2A] Registry enabled: validate=strict max_card_size=65536 rate_limit=10/min binding_url=mqtt://localhost:1883
[A2A] registry warm-up restored N agent card(s) from retained messages
[A2A] HTTP JSON-RPC gateway enabled at /a2a/v1/{org}/{unit}/{agent} via 127.0.0.1:1883
```

两个容易踩的点：

- **管理 API 用的是 Dashboard 的 Basic Auth**（默认 `admin` / `public`），不是 `config.yaml` 里 MQTT 用户的账号密码。
- **`/a2a/v1/...` 网关不经过 Dashboard 鉴权**，它只认自己配置的 bearer token；没配 token 时是敞开的。

---

## 1. 五层测试矩阵

| 层 | 验证什么 | 跑在哪 | 命令 | 耗时 |
| --- | --- | --- | --- | --- |
| L1 契约 | 线格式、JSON-RPC 映射、QoS 语义、PUBACK 语义、流式事件 | 进程内 broker，无需 Docker | `go test ./tests/contract -run A2A -count=1` | ~3s |
| L2 闭环 | 真实集群上「注册 → 发现 → 发任务 → 收 Artifact → 注销」 | 运行中的集群 | 浏览器 `#a2a` 页面，或 `node tools/a2a-p0-smoke.mjs` | ~2s |
| L3 专项 | 工作池分发、身份绑定、限额、状态流转、网关错误面 | 运行中的集群 | `node tools/a2a-suite.mjs`（浏览器页面覆盖其中一部分） | ~15s |
| L4 观测 | 指标、管理 API、状态一致性 | 集群 + Prometheus | `curl` / Dashboard | 即时 |
| L5 性能 | 注册吞吐、发现查询、Hook 开销 | 本机基准 / k6 | `go test ./tests/load -bench A2ABaseline` | ~2s |

**建议顺序**：L1 挂了说明协议实现有问题，先别上集群；L1 全绿再跑 L2/L3，这两层挂了通常是部署/配置/Hook 装配问题；L4/L5 用来做回归基线和容量评估。

---

## 2. 浏览器里的 A2A 实验室（最快上手）

打开 <https://grovemq-lab.riemann-chow.cn/#a2a>（或本地 `index.html#a2a`），页面上就能跑完整闭环——不需要 Node，也不需要命令行。

| 区块 | 作用 |
| --- | --- |
| 1 · 连接与身份 | 填 WebSocket 地址（可从「连接管理」一键载入），建立控制台连接并自动订阅 `$a2a/v1/discovery/#` |
| 2 · Agent 模拟器 | 以 `org/unit/agent` 身份接入、发布保留卡片、订阅 `.../requests` 并自动应答 |
| 3 · 发现 | 从保留消息列出所有 Agent 卡片，点「填入」直接带到调用区 |
| 4 · 工作池分发 | 起 N 个 worker 用 `$share/{group}/...` 抢同一个请求主题，统计每个 worker 的消费数 |
| 5 · 调用 Agent | 发 `message/send` / `message/stream` / `tasks/get`，带 Response Topic + Correlation Data |
| 调用结果 | 往返耗时、Task 状态、Artifact 数、断言集 |
| 事件时间线 | 逐条记录发布、接收与流式事件，可直接截图当证据 |

Agent 模拟器有四种应答模式，分别对应四类验证：

| 模式 | 行为 | 用来验证 |
| --- | --- | --- |
| `COMPLETED + Artifact` | 直接回终态任务 | 主链路 |
| `WORKING → 分片 → COMPLETED` | 先往 `tasks/{id}/status`、`/artifacts` 推流式事件，再回终态 | 流式订阅 |
| `FAILED` | 回 FAILED + `status.message` | 失败语义 |
| `不自动应答` | 丢弃请求 | 调用端超时与错误处理 |

每次调用会自动跑六项断言：JSON-RPC 2.0、ID 回显、Correlation 匹配、Content Type、终态、Artifact（FAILED 时改为校验 `status.message`）。六项全部为硬断言，任何一项不满足都会判失败。

页面不调用 Dashboard 的管理 API，全部走 MQTT，所以**不需要 CORS**，也不必对外暴露 18083。

---

## 3. L1：契约测试（进程内，秒级）

在 GroveMQ 仓库根目录：

```bash
go test ./tests/contract -run A2A -count=1 -v
```

这一层自己起一个 `broker.New(...)`，用裸 MQTT 报文收发，所以**不依赖任何外部环境**，适合放进 CI。

| 用例 | 覆盖点 |
| --- | --- |
| `TestA2ARegistryDiscoveryLoop` | 卡片注册 → 保留消息发现 → 状态跟踪 |
| `TestA2ADoDDiscoveryAndUnregister` | 注册/注销闭环（DoD 口径） |
| `TestA2ADoDUnknownAgentError` | 未知 agent 的错误语义 |
| `TestA2AHTTPJSONRPCToMQTTTaskExchange` | HTTP 网关 → MQTT agent → Task 回程，含 `sendMessage` 别名 |
| `TestA2APUBACKCarriesSemanticError` | PUBACK 携带 `a2a-error` 用户属性 |
| `TestA2AContractStreamingEndToEnd` | `message/stream` + `tasks/{id}/status` + `/artifacts` |
| `TestA2ASharedSubscriptionWorkPool` | `$share` 工作池恰好一次分发 |
| `TestA2AContractRequestIdentityBinding` | `a2a_request_auth` 身份绑定 |
| `TestA2AContractGatewayBearerAuth` | 网关 bearer token |
| `TestA2ACompatPushConfigRoundTrip` / `Unsupported` | Push Config 方法兼容性 |
| `TestA2ACompatExtendedCard` | 扩展 Agent Card |
| `TestA2ATaskStorePersistence` | 任务存储持久化 |
| `TestA2ASharedRequestTopicHelpers` | `$share` topic 拼装/解析 |

单跑某一个：

```bash
go test ./tests/contract -run 'TestA2ASharedSubscriptionWorkPool' -count=1 -v
```

---

## 4. L2：真实集群闭环（P0）

```bash
cd grovemq-lab
npm install                       # 只需一次，装 mqtt
node tools/a2a-p0-smoke.mjs
```

八步，每步都断言，全绿才算链路通：

```
[1/8] preflight            registry 已启用
[2/8] agent connect        clientId == {org}/{unit}/{agent}，订阅 .../requests
[3/8] register agent card  发布到 $a2a/v1/discovery/...（QoS1 + RETAIN），registry 状态 online
[4/8] discover agent       新客户端从保留消息拿到卡片
[5/8] send task over MQTT  message/send + Response Topic + Correlation Data
[6/8] receive completed task  Correlation 匹配、state=COMPLETED、Artifact 内容
[7/8] HTTP gateway         同一条任务走 /a2a/v1/{org}/{unit}/{agent}
[8/8] unregister agent     空载荷 RETAIN 清卡，registry 移除
```

常用参数：

```bash
node tools/a2a-p0-smoke.mjs \
  --broker=mqtt://127.0.0.1:1883 \
  --admin=http://127.0.0.1:18083 \
  --agent=acme/weather/agent-1 \
  --skip-gateway          # 只测 MQTT 路径
```

脚本是**幂等**的：每次都会清掉自己创建的保留卡片，可以反复跑。

---

## 5. L3：真实集群专项

```bash
node tools/a2a-suite.mjs              # 全部
node tools/a2a-suite.mjs --list       # 看用例
node tools/a2a-suite.mjs --case=workpool,identity
```

| 用例 | 验证的行为 | 通过标准 |
| --- | --- | --- |
| `workpool` | `$share/{group}/.../requests` 工作池 | 9 条任务分给 3 个 worker，总数 9、去重后 9，实测 3/3/3 |
| `identity` | Client ID 必须等于 discovery 主题里的地址 | PUBACK `0x87`，且卡片没进 registry |
| `oversize` | `max_card_size` 限额 | 66 KB 卡片被拒，`rejected_by_size` 计数 +1 |
| `validate` | strict schema 校验 | 缺 `skills` 的卡片被拒，`validation_failures` 计数 +1 |
| `offline` | 连接状态 → registry 状态 | 干净 DISCONNECT 后状态 `online` → `offline`，`status_source=agent` |
| `gateway` | HTTP 网关错误面 | 非法地址 400 / 版本不支持 -32009 / 方法不存在 -32601 / 坏 JSON 400 / 无响应者返回错误而非挂死 |

这一层专门覆盖「进程内测试测不出来、只有真实部署才会暴露」的问题：Hook 装配顺序、ACL 叠加、共享订阅在 `$` 主题上的行为、注册限额、网关超时。

> 写自己的用例时注意两个坑：
> 1. **请求主题上的消息必须是合法 JSON-RPC 信封**，broker 会做任务校验，塞任意 JSON 会被静默丢掉。
> 2. **PUBACK 失败时 mqtt.js 抛异常而不是返回结果**，用 `publishExpectingRejection()` 才能读到 reason code。

---

## 6. L4：观测面（出了问题看哪里）

### 管理 API（Dashboard 端口，Basic Auth）

| 接口 | 用途 |
| --- | --- |
| `GET /api/v5/a2a/stats` | 注册数 / 在线数 / 校验失败 / 限流 / 超限拒绝 |
| `GET /api/v5/a2a/agents` | 全量 agent 卡片与状态 |
| `GET /api/v5/a2a/agents/{org}%2F{unit}%2F{agent}` | 单个 agent 详情（地址里的 `/` 要编码成 `%2F`） |

```bash
curl -u admin:public http://localhost:18083/api/v5/a2a/stats
curl -u admin:public http://localhost:18083/api/v5/a2a/agents
```

### Prometheus 指标（metrics 端口）

```bash
curl -s http://localhost:8082/metrics | grep '^a2a_'
```

| 指标 | 含义 | 异常信号 |
| --- | --- | --- |
| `a2a_registry_agents{status="online\|offline\|total"}` | 注册规模 | online 长期低于 total 说明 agent 掉线没重连 |
| `a2a_registrations_total{result=...}` | 注册结果分布 | `rejected_invalid` 涨说明客户端卡片不对 |
| `a2a_card_validation_failures` | 卡片校验失败 | 突增通常是 SDK 升级后字段变更 |
| `a2a_status_changes{source,status}` | 状态翻转来源 | `source=broker` 多说明是被 broker 判定掉线 |
| `a2a_tasks_total` / `a2a_task_duration_seconds` | 任务量与耗时 | 用来看 P99 与超时比例 |
| `a2a_gateway_requests_total{method,result}` | 网关请求 | `result=rpc_error/unauthorized` 突增要查调用方 |

### Dashboard

浏览器打开 `http://localhost:18083`，登录后看 A2A Agents 页（在线状态、卡片内容）。

---

## 7. L5：性能与容量

```bash
# 注册/发现/Hook 的微基准
go test ./tests/load -bench A2ABaseline -benchtime=1x -run '^$'

# 压测脚本（需要 k6）
k6 run tests/load/k6_stress.js
```

四个基准分别量：保留消息批量写入、保留消息批量查询（200 卡片/次）、身份 Hook 单次开销、注册关闭时 Hook 的底噪。改 A2A 相关代码后跑一遍，跟基线对比。

---

## 8. 手工验证（浏览器控制台片段）

日常验证用第 2 节的页面就够了，下面这些片段留给「页面没覆盖到的角落」，比如直接查注册表、直接打网关。

```js
// 看当前注册了哪些 agent
await (await fetch('http://localhost:18083/api/v5/a2a/agents', {
  headers: { Authorization: 'Basic ' + btoa('admin:public') }
})).json()

// 直接打网关（无 agent 响应时会在 5s 后报错，属正常）
await (await fetch('http://localhost:18083/a2a/v1/acme/weather/agent-1', {
  method: 'POST',
  headers: { 'Content-Type': 'application/a2a+json', 'A2A-Version': '1.0' },
  body: JSON.stringify({ jsonrpc: '2.0', id: '1', method: 'message/send',
    params: { message: { messageId: 'm1', role: 'ROLE_USER', parts: [{ text: 'hi' }] } } })
})).json()
```

---

## 9. 已知缺口（测出来的真实问题，不是测试脚本的问题）

| 缺口 | 现象 | 影响 | 状态 |
| --- | --- | --- | --- |
| ~~MQTT 5 Content Type 转发丢失~~ | agent 回复带 `application/a2a+json`，订阅端收到的 `properties.contentType` 是 `undefined` | 依赖 Content Type 分发的 A2A SDK 会判不出载荷类型 | **已修**：`session.Publish` 增加 `ContentType` 字段，入站提取、路由、出站编码（0x03）全链路透传；单元测试 + 真实集群 smoke 验证 |
| 拒绝原因码过于笼统 | 卡片超限、schema 非法都返回 `0x87 Not authorized` | 客户端无法区分「无权限」和「卡片不合格」 | 未修；应为 `0x95 Packet too large` / `0x97 Quota exceeded` |
| 网关超时错误泄漏内部细节 | 无响应者时返回 `-32101`，message 里带 `read tcp 127.0.0.1:xxxx->127.0.0.1:1883: i/o timeout` | 暴露内网拓扑，且不是标准 A2A 错误名 | 未修；应映射为 `AgentNotAvailable` |
| 注册限流按分钟窗口 | 同一 agent 一分钟内多次注册/注销会命中 `rate_limited` | 高频重启的 agent 会注册失败 | 设计如此，测试时给每个用例用不同地址 |

`tools/a2a-p0-smoke.mjs` 的第 6 步现在把 Content Type 作为硬断言，不再需要 `--strict-content-type`（该选项已移除）。
