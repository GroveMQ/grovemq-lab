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
- **A2A lab**: a browser page that runs the whole A2A over MQTT loop — a simulated agent publishes its Agent Card, third parties discover it from the retained card, callers send `message/send` with MQTT 5 Response Topic + Correlation Data, and every call is checked against six assertions. Also covers streaming events, failure semantics, caller timeouts and `$share` work-pool distribution.
- **A2A over MQTT smoke test**: a Node script drives the same loop headlessly, for CI.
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
cd grovemq-lab
python3 -m http.server 8080
```

Open <http://localhost:8080>. You can also open `index.html` directly — MQTT.js is bundled in `vendor/` and there are no external CDN dependencies.

### 3. First run

1. Go to **Connections**, check the default `ws://localhost:8087/mqtt` host, port and credentials, then click **Test connection**.
2. Go to **Subscription & message stream** and add a subscription such as `lab/#`.
3. Go to **Publish** and send a message to `lab/test`; confirm it appears in the message stream.
4. Go to **QoS lab**, select a scenario and click **Run test**. The statistics, handshake timeline and assertions in the result panel all come from real messages and packets.

The workbench defaults to `ws://localhost:8087/mqtt` for `ws` and `wss://localhost:8084/mqtt` for `wss`.

## A2A over MQTT

A2A is off by default and the flags are read at startup only:

```yaml
broker:
  a2a_registry:
    enabled: true
  a2a_gateway:
    enabled: true
```

### In the browser (no tooling required)

Open **A2A lab** in the sidebar (or `#a2a`) and you can run the whole loop on one page:

1. connect to the broker (the URL is prefilled from your saved connection profiles)
2. start the simulated agent — it registers an Agent Card, subscribes to `.../requests` and answers automatically
3. watch the agent appear under **Discovery**, read back from the retained card
4. send a task and read the six assertions: JSON-RPC 2.0, ID echo, correlation match, Content Type, terminal state, artifacts
5. run the work-pool test to see `$share` distribute tasks across workers
6. unregister and confirm the card disappears

The simulated agent has four reply modes — completed with an artifact, streaming (`WORKING` → artifacts → `COMPLETED`), failed, and silent (to test caller timeouts). The page talks MQTT only, so it needs no CORS and never touches the dashboard admin API.

### From the command line

`tools/a2a-p0-smoke.mjs` proves the whole A2A over MQTT path against a live node in a single run:

1. an agent connects with a Client ID equal to its `{org}/{unit}/{agent}` address
2. the agent publishes an Agent Card to `$a2a/v1/discovery/{org}/{unit}/{agent}` (QoS 1 + RETAIN) and the Registry indexes it
3. a third party discovers the agent from the retained card
4. a caller sends a JSON-RPC `message/send` to `$a2a/v1/{org}/{unit}/{agent}/requests` carrying MQTT 5 Response Topic + Correlation Data
5. the agent answers with a `COMPLETED` Task that carries an Artifact
6. the same task also runs through the HTTP JSON-RPC gateway on the dashboard port
7. the agent unregisters by clearing the retained card

Then run:

```bash
npm install
node tools/a2a-p0-smoke.mjs --broker=mqtt://127.0.0.1:1883 --admin=http://127.0.0.1:18083
```

| Flag | Env var | Default | Meaning |
| --- | --- | --- | --- |
| `--broker` | `GROVEMQ_A2A_BROKER` | `mqtt://127.0.0.1:1883` | MQTT endpoint (`mqtt://` or `ws://`) |
| `--admin` | `GROVEMQ_ADMIN_URL` | `http://127.0.0.1:18083` | Dashboard port: admin API + HTTP JSON-RPC gateway |
| `--user` / `--pass` | `GROVEMQ_ADMIN_USER` / `GROVEMQ_ADMIN_PASS` | `admin` / `public` | Dashboard basic-auth credentials |
| `--agent` | `GROVEMQ_A2A_AGENT` | `acme/weather/agent-1` | Three-part agent address used by the test |
| `--skip-gateway` | `GROVEMQ_A2A_SKIP_GATEWAY` | off | Skip step 6 |
| `--strict-content-type` | `GROVEMQ_A2A_STRICT_CONTENT_TYPE` | off | Treat a missing `application/a2a+json` Content Type as a failure |
| `--timeout` | `GROVEMQ_A2A_TIMEOUT_MS` | `5000` | Per-step wait budget in milliseconds |

The script exits with code 0 only when every step passes, and it always clears the retained Agent Card it created, so repeated runs are idempotent.

### Live-cluster suite

`tools/a2a-suite.mjs` covers the behaviours that only appear against a real deployment — hook wiring, identity binding, registration limits, status transitions and the gateway error surface:

```bash
node tools/a2a-suite.mjs              # every case
node tools/a2a-suite.mjs --list       # list cases
node tools/a2a-suite.mjs --case=workpool,identity
```

| Case | Proves |
| --- | --- |
| `workpool` | `$share/{group}/.../requests` delivers every request to exactly one worker |
| `identity` | a client may only register the Agent Card of its own address |
| `oversize` | cards above `max_card_size` are rejected |
| `validate` | schema-invalid cards are rejected under strict validation |
| `offline` | a clean disconnect flips the registry status to `offline` |
| `gateway` | invalid address / bad version / unknown method / malformed body / no responder |

See [A2A-TESTING.md](A2A-TESTING.md) for the full five-layer test plan, the observability surface (admin API, Prometheus metrics, dashboard) and the list of known gaps.

> **Known gap**: the broker currently drops the MQTT 5 Content Type property when forwarding a PUBLISH (the internal `session.Publish` message has no field for it), so step 6 reports a warning instead of a pass. Use `--strict-content-type` once the broker forwards it.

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
│   ├── a2a.js          # A2A lab: simulated agent, discovery, caller, work pool
│   ├── reports.js      # run history and export
│   ├── cluster.js      # cross-node routing test
│   └── app.js          # navigation and module initialization
├── tools/
│   ├── a2a-lib.mjs      # shared A2A test helpers (config, MQTT, payloads)
│   ├── a2a-p0-smoke.mjs # P0 closed loop: register -> discover -> task -> unregister
│   └── a2a-suite.mjs    # live-cluster cases (work pool, identity, limits, gateway)
├── A2A-TESTING.md      # five-layer A2A test plan and known gaps
├── package.json        # dev dependency for the A2A tests (mqtt)
└── vendor/mqtt.min.js  # bundled MQTT.js browser build (v5.10.4)
```

## Known limitations

- The browser can only use MQTT over WebSocket. If the broker does not enable `websocket_port`, enable it first or put a WebSocket gateway in front of it.
- Connection profiles, sample messages and run reports are stored in the current browser's localStorage; clearing browser data removes them.
- This version includes a predefined scenario library; a custom scenario editor is not implemented yet.
- QoS 1/2 semantics are determined from the real message set together with captured packets. If the broker does not return the expected acknowledgements, the corresponding assertions fail with a clear message.

## License

Apache-2.0, consistent with the main GroveMQ repository.
