# GroveMQ Lab

<p align="right">
  <a href="README.md">English</a> · <a href="README.zh-CN.md">简体中文</a>
</p>

GroveMQ Lab is an MQTT testing workbench for developers and testers. Connect a broker, publish and subscribe to messages, inspect packets, and run real end-to-end QoS assertions from the browser.

## Features

- **Connection management**: multiple broker profiles (WebSocket / WSS), MQTT 3.1.1 / 5.0, authentication, TLS URLs, Last Will and Testament, session properties. Profiles are stored in the browser.
- **Publishing**: topic, QoS 0/1/2, retain, text / JSON / hex payloads, MQTT 5 properties (Message Expiry, Payload Format, Response Topic, Correlation Data, User Properties), and burst publishing.
- **Subscription and message stream**: topic filters, QoS, No Local / Retain As Published / Retain Handling, shared subscription groups (`g1` becomes `$share/g1/<topic>`), live messages with details (payload, hex, properties).
- **QoS assurance tests**: the publisher and subscriber can use different connections (different broker nodes). Built-in scenarios: QoS 0, QoS 1, QoS 2, QoS downgrade, reconnect and redelivery, and ordering / duplicate detection. Reports lost, duplicate and out-of-order messages, average and P99 latency, plus assertion results.
- **Packet tracing**: captures CONNECT, CONNACK, PUBLISH, PUBACK, PUBREC, PUBREL, PUBCOMP, SUBSCRIBE, SUBACK and other packets via MQTT.js `packetsend` / `packetreceive` events.
- **Cluster routing test**: choose different nodes as publisher and subscriber, then reuse the QoS engine to verify cross-node delivery and latency.
- **Test reports**: run history, assertion details and JSON export. All data stays in browser localStorage and is never uploaded.

## Quick start

### 1. Enable the GroveMQ WebSocket gateway

Browsers cannot use the MQTT TCP port directly, so the workbench connects over MQTT over WebSocket. In GroveMQ's `config.yaml`, set:

```yaml
broker:
  websocket_port: ":8083"   # any free port; leave empty to disable the gateway
```

After restarting the broker, connect to `ws://<host>:8083/mqtt` (use `wss://` for WSS).

> Accounts such as `test/test` in the repository `config.yaml` are demo credentials. Do not use them on a public network.

### 2. Start the workbench

This project is a zero-build static site; any static server works:

```bash
cd groemq-lab
python3 -m http.server 8080
```

Open <http://localhost:8080>. You can also open `index.html` directly — MQTT.js is bundled in `vendor/` and there are no external CDN dependencies.

### 3. First run

1. Go to **Connections**, check the default `ws://localhost:8083/mqtt` host, port and credentials, then click **Test connection**.
2. Go to **Subscription & message stream** and add a subscription such as `lab/#`.
3. Go to **Publish** and send a message to `lab/test`; confirm it appears in the message stream.
4. Go to **QoS lab**, select a scenario and click **Run test**. The statistics, handshake timeline and assertions in the result panel all come from real messages and packets.

## QoS test semantics

| Scenario | Publish QoS | Subscribe QoS | Key assertions |
| --- | --- | --- | --- |
| QoS 0, at most once | 0 | 0 | No duplicates, received count not greater than sent, valid packet |
| QoS 1, at least once | 1 | 1 | No business message lost, PUBACK present, duplicates marked DUP |
| QoS 2, exactly once | 2 | 2 | No loss, no duplicates, complete PUBREC/PUBREL/PUBCOMP, in-order delivery |
| QoS downgrade | 2 | 1 | Effective QoS = 1, no loss, no duplicates |
| Reconnect and redelivery | 1 | 1 (persistent session) | Session Present = true, business messages complete after reconnect |
| Ordering and duplicate detection | 1 | 1 | No out-of-order delivery, no loss, no duplicates |

Each test appends a run ID to the topic (`lab/qos/test/<runId>`) so runs do not interfere with each other. Every payload carries `seq` and `sentAt`, which are used to compute loss, duplicates, out-of-order delivery and end-to-end latency. The handshake timeline is built from real packet timestamps captured on the publisher connection.

## Project structure

```
grovemq-lab/
├── index.html          # single-page app entry point
├── css/styles.css      # styles
├── js/
│   ├── utils.js        # event bus, storage, formatting, drawer and toasts
│   ├── connections.js  # connection profiles and MQTT client lifecycle
│   ├── publisher.js    # publishing and MQTT 5 properties
│   ├── subscriber.js   # subscriptions, message stream, message details
│   ├── trace.js        # packet capture and details
│   ├── scenarios.js    # predefined scenario definitions
│   ├── qos-lab.js      # end-to-end QoS engine and assertions
│   ├── reports.js      # run history and export
│   ├── cluster.js      # cross-node routing test
│   └── app.js          # navigation and module initialization
└── vendor/mqtt.min.js  # bundled MQTT.js browser build (v5.10.4)
```

## Known limitations

- The browser can only use MQTT over WebSocket. If the broker does not enable `websocket_port`, enable it first or put a WebSocket gateway in front of it.
- Connection profiles, sample messages and run reports are stored in the current browser's localStorage; clearing browser data removes them.
- This version includes a predefined scenario library; a custom scenario editor is not implemented yet.
- QoS 1/2 semantics are determined from the real message set together with captured packets. If the broker does not return the expected acknowledgements, the corresponding assertions fail with a clear message.

## License

Apache-2.0, consistent with the main GroveMQ repository.
