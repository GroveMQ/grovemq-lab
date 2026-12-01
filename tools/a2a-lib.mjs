/**
 * Shared helpers for the A2A over MQTT test scripts.
 *
 * Everything here is deliberately dependency-light: only the `mqtt` package is
 * required, so the scripts run against any live GroveMQ node without a build
 * step. The helpers mirror the wire format documented in
 * docs/design/A2A_OVER_MQTT_SPEC.md.
 */

import mqtt from 'mqtt';

/* --------------------------------------------------------------- constants */

export const TOPIC_PREFIX = '$a2a/v1/';
export const DISCOVERY_PREFIX = '$a2a/v1/discovery/';
export const REQUEST_SUFFIX = '/requests';
export const STATUS_SUFFIX = '/status';
export const ARTIFACT_SUFFIX = '/artifacts';
export const SHARED_PREFIX = '$share/';
export const CONTENT_TYPE = 'application/a2a+json';
export const A2A_VERSION = '1.0';

export const STATE = {
  SUBMITTED: 'SUBMITTED',
  WORKING: 'WORKING',
  COMPLETED: 'COMPLETED',
  FAILED: 'FAILED',
  CANCELED: 'CANCELED',
  INPUT_REQUIRED: 'INPUT_REQUIRED',
  REJECTED: 'REJECTED',
  AUTH_REQUIRED: 'AUTH_REQUIRED',
};

/* ------------------------------------------------------------------- color */

const COLOR = Boolean(process.stdout.isTTY) && !process.env.NO_COLOR;
const paint = (code, s) => (COLOR ? `\u001b[${code}m${s}\u001b[0m` : s);

export const color = {
  dim: (s) => paint('2', s),
  bold: (s) => paint('1', s),
  green: (s) => paint('32', s),
  red: (s) => paint('31', s),
  cyan: (s) => paint('36', s),
  yellow: (s) => paint('33', s),
};

/* ------------------------------------------------------------------ config */

const num = (v, fallback) => {
  const n = Number(v);
  return Number.isFinite(n) && n > 0 ? n : fallback;
};

/** Parse `--key=value` / `--flag` pairs from argv. */
export function parseArgs(argv = process.argv) {
  const out = {};
  for (const raw of argv.slice(2)) {
    if (!raw.startsWith('--')) continue;
    const body = raw.slice(2);
    const eq = body.indexOf('=');
    if (eq === -1) out[body] = '1';
    else out[body.slice(0, eq)] = body.slice(eq + 1);
  }
  return out;
}

/**
 * Resolve the runtime configuration from flags, then environment, then
 * defaults. Flags always win so a one-off run does not need exports.
 */
export function resolveConfig(argv = process.argv) {
  const args = parseArgs(argv);
  return {
    args,
    broker: args.broker || process.env.GROVEMQ_A2A_BROKER || 'mqtt://127.0.0.1:1883',
    admin: (args.admin || process.env.GROVEMQ_ADMIN_URL || 'http://127.0.0.1:18083').replace(/\/+$/, ''),
    adminUser: args.user || process.env.GROVEMQ_ADMIN_USER || 'admin',
    adminPass: args.pass || process.env.GROVEMQ_ADMIN_PASS || 'public',
    agent: args.agent || process.env.GROVEMQ_A2A_AGENT || 'acme/weather/agent-1',
    timeout: num(args.timeout || process.env.GROVEMQ_A2A_TIMEOUT_MS, 5000),
    strictContentType: Boolean(args['strict-content-type']) || process.env.GROVEMQ_A2A_STRICT_CONTENT_TYPE === '1',
  };
}

/* --------------------------------------------------------------- assertions */

export function assertTrue(cond, message) {
  if (!cond) throw new Error(message);
}

export function assertEqual(actual, expected, what) {
  if (actual !== expected) {
    throw new Error(`${what}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
  }
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/* ---------------------------------------------------------------- reporter */

/**
 * Collects per-step results, prints a consistent PASS/WARN/FAIL trace and
 * turns the run into an exit code. One reporter per script run.
 */
export class Reporter {
  constructor(total) {
    this.total = total;
    this.results = [];
    this.step = 'startup';
  }

  /** Print the step header and make it the current step for error attribution. */
  begin(index, label) {
    this.step = label;
    const counter = this.total ? `[${index}/${this.total}]` : `[${index}]`;
    console.log(color.bold(`${counter} ${label}`));
  }

  pass(note = '') {
    this.results.push({ step: this.step, ok: true, note });
    console.log(`${color.green('  PASS')}  ${note ? color.dim(note) : ''}`);
  }

  warn(note = '') {
    this.results.push({ step: this.step, ok: true, warn: true, note });
    console.log(`${color.yellow('  WARN')}  ${color.yellow(note)}`);
  }

  skip(note = '') {
    this.results.push({ step: this.step, ok: true, skipped: true, note });
    console.log(`${color.dim(`  SKIP  ${note}`)}`);
  }

  fail(note = '') {
    this.results.push({ step: this.step, ok: false, note });
    console.log(`${color.red('  FAIL')}  ${color.red(note)}`);
  }

  /** Record an unexpected exception against the current step. */
  error(err) {
    const note = String(err?.message || err);
    console.log('');
    console.log(color.red(`  ERROR  ${note}`));
    if (!this.results.some((r) => !r.ok)) this.results.push({ step: this.step, ok: false, note });
  }

  summary(title) {
    const failed = this.results.filter((r) => !r.ok);
    const warned = this.results.filter((r) => r.warn);
    const skipped = this.results.filter((r) => r.skipped);
    console.log('');
    if (failed.length === 0) {
      const extra = [warned.length ? `${warned.length} warning(s)` : '', skipped.length ? `${skipped.length} skipped` : '']
        .filter(Boolean)
        .join(', ');
      console.log(color.green(color.bold(`${title} PASSED (${this.results.length} steps${extra ? `, ${extra}` : ''})`)));
      return 0;
    }
    console.log(color.red(color.bold(`${title} FAILED (${failed.length}/${this.results.length} steps)`)));
    for (const f of failed) console.log(color.red(`  - ${f.step}: ${f.note}`));
    return 1;
  }
}

/* ------------------------------------------------------------- MQTT helpers */

/** Connect with MQTT 5 and no auto-reconnect, so failures surface fast. */
export async function connect(cfg, clientId, extra = {}) {
  return mqtt.connectAsync(cfg.broker, {
    protocolVersion: 5,
    clientId,
    clean: true,
    keepalive: 30,
    reconnectPeriod: 0,
    connectTimeout: cfg.timeout,
    ...extra,
  });
}

/** Resolve with the next message that satisfies `matcher`, or reject on timeout. */
export function waitForMessage(client, matcher, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const cleanup = () => {
      clearTimeout(timer);
      client.removeListener('message', onMessage);
    };
    const onMessage = (topic, payload, packet) => {
      if (!matcher(topic, payload, packet)) return;
      cleanup();
      resolve({ topic, payload, packet });
    };
    const timer = setTimeout(() => {
      cleanup();
      reject(new Error(`no matching message within ${timeoutMs}ms`));
    }, timeoutMs);
    client.on('message', onMessage);
  });
}

/** Resolve with the next emit of `event` on `emitter`, or reject on timeout. */
export function waitForEvent(emitter, event, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`event "${event}" not seen within ${timeoutMs}ms`)), timeoutMs);
    emitter.once(event, (...args) => {
      clearTimeout(timer);
      resolve(args);
    });
  });
}

/** Collect every message matching `matcher` until `ms` elapse or `count` is hit. */
export function collectMessages(client, matcher, { ms = 2000, count = Infinity } = {}) {
  return new Promise((resolve) => {
    const seen = [];
    const onMessage = (topic, payload, packet) => {
      if (!matcher(topic, payload, packet)) return;
      seen.push({ topic, payload, packet });
      if (seen.length >= count) finish();
    };
    const finish = () => {
      clearTimeout(timer);
      client.removeListener('message', onMessage);
      resolve(seen);
    };
    const timer = setTimeout(finish, ms);
    client.on('message', onMessage);
  });
}

/* -------------------------------------------------------------- admin API */

/** GET an admin endpoint; unwraps the `{code, data}` envelope. */
export async function adminGet(cfg, path) {
  const auth = Buffer.from(`${cfg.adminUser}:${cfg.adminPass}`).toString('base64');
  const resp = await fetch(`${cfg.admin}${path}`, {
    headers: { Authorization: `Basic ${auth}` },
    signal: AbortSignal.timeout(cfg.timeout),
  });
  const text = await resp.text();
  if (!resp.ok) throw new Error(`GET ${path} -> ${resp.status} ${text.trim()}`);
  const body = JSON.parse(text);
  if (body.code !== 0) throw new Error(`GET ${path} -> code ${body.code}: ${body.message || ''}`);
  return body.data;
}

/** Poll the registry until `predicate(list)` is true or the budget runs out. */
export async function pollAgents(cfg, predicate, { attempts = 25, intervalMs = 100 } = {}) {
  let list = [];
  for (let i = 0; i < attempts; i += 1) {
    list = (await adminGet(cfg, '/api/v5/a2a/agents')) || [];
    if (predicate(list)) return list;
    await sleep(intervalMs);
  }
  return list;
}

/** Find one registry entry by address. */
export async function findAgent(cfg, address) {
  const list = await adminGet(cfg, '/api/v5/a2a/agents');
  return (list || []).find((a) => a.address === address) || null;
}

/* ---------------------------------------------------------------- payloads */

/** Build an Agent Card that satisfies strict schema validation. */
export function agentCard(cfg, address, overrides = {}) {
  const [org, unit, agent] = address.split('/');
  const endpoint = `mqtt://${cfg.broker.replace(/^mqtts?:\/\//, '')}/${address}`;
  return {
    name: `GroveMQ Lab Agent ${agent}`,
    description: 'Answers a fixed forecast so the A2A over MQTT path can be verified end to end.',
    version: '1.0.0',
    url: endpoint,
    supportedInterfaces: [
      { url: endpoint, protocolBinding: 'A2A-over-MQTT', protocolVersion: A2A_VERSION },
    ],
    capabilities: { streaming: true, pushNotifications: false },
    defaultInputModes: ['text/plain'],
    defaultOutputModes: ['text/plain'],
    skills: [
      { id: 'forecast', name: 'Forecast', description: 'Return the current forecast for a city.', tags: ['weather', 'forecast'] },
    ],
    metadata: { org, unit, agent, source: 'grovemq-lab' },
    ...overrides,
  };
}

/** A2A JSON-RPC `message/send` envelope. */
export function messageSendRequest(rpcId, text = 'What is the forecast for Shanghai?', messageId = `msg-${rpcId}`) {
  return {
    jsonrpc: '2.0',
    id: rpcId,
    method: 'message/send',
    params: {
      message: {
        messageId,
        role: 'ROLE_USER',
        parts: [{ kind: 'text', text }],
        metadata: { city: 'Shanghai' },
      },
    },
  };
}

/** A completed Task carrying one text Artifact. */
export function completedTask(taskId, text = 'Shanghai: 24C, clear skies') {
  return {
    id: taskId,
    contextId: `ctx-${taskId}`,
    status: { state: STATE.COMPLETED, timestamp: new Date().toISOString() },
    artifacts: [
      {
        artifactId: `${taskId}-art-1`,
        name: 'forecast',
        description: 'Shanghai forecast',
        parts: [{ kind: 'text', text }],
      },
    ],
  };
}

/** A JSON-RPC success response wrapping a Task. */
export function taskResponse(rpcId, task) {
  return { jsonrpc: '2.0', id: rpcId, result: task };
}

/**
 * Publish a task request and return the pending reply promise without awaiting
 * it. Use this when the responder is driven by the same script and must run
 * between the publish and the reply.
 */
export async function publishTaskRequest(cfg, caller, { address, replyTopic, request, correlation }) {
  const corr = correlation || Buffer.from(`corr-${request.id}`);
  const reply = waitForMessage(
    caller,
    (t, _p, pk) => t === replyTopic && pk.properties?.correlationData?.equals?.(corr),
    cfg.timeout,
  );
  const ack = await caller.publishAsync(`${TOPIC_PREFIX}${address}${REQUEST_SUFFIX}`, Buffer.from(JSON.stringify(request)), {
    qos: 1,
    properties: {
      responseTopic: replyTopic,
      correlationData: corr,
      contentType: CONTENT_TYPE,
      userProperties: { 'A2A-Version': A2A_VERSION },
    },
  });
  return { ack, reply, correlation: corr };
}

/** Publish a request and wait for the correlated reply on `replyTopic`. */
export async function sendTaskOverMqtt(cfg, caller, options) {
  const { ack, reply, correlation } = await publishTaskRequest(cfg, caller, options);
  return { ack, correlation, reply: await reply };
}

/** POST a JSON-RPC request to the HTTP gateway on the dashboard port. */
export async function gatewayCall(cfg, address, request, { headers = {}, timeoutMs } = {}) {
  const resp = await fetch(`${cfg.admin}/a2a/v1/${address}`, {
    method: 'POST',
    headers: { 'Content-Type': CONTENT_TYPE, 'A2A-Version': A2A_VERSION, ...headers },
    body: typeof request === 'string' ? request : JSON.stringify(request),
    signal: AbortSignal.timeout(timeoutMs || cfg.timeout * 2),
  });
  const text = await resp.text();
  let body = null;
  try {
    body = JSON.parse(text);
  } catch {
    /* non-JSON error pages are reported through `text` */
  }
  return { status: resp.status, body, text };
}

/** Close every client, ignoring individual failures. */
export async function closeAll(clients) {
  for (const c of clients) {
    try {
      if (c.connected) await c.endAsync();
      else c.end(true);
    } catch {
      /* best effort */
    }
  }
}

/**
 * Publish and interpret an MQTT 5 PUBACK that carries a failure reason.
 *
 * mqtt.js turns a PUBACK with reason code >= 0x80 into a thrown
 * `ErrorWithReasonCode` instead of resolving, so callers that expect a
 * rejection (identity mismatch, oversized card, schema failure) need this
 * wrapper to read the reason code back.
 */
export async function publishExpectingRejection(client, topic, payload, options = {}) {
  try {
    const ack = await client.publishAsync(topic, payload, options);
    return { rejected: false, reasonCode: ack?.reasonCode ?? 0 };
  } catch (err) {
    // Numeric `code` is an MQTT reason code; string codes are socket errors.
    if (typeof err?.code === 'number') return { rejected: true, reasonCode: err.code, error: err };
    throw err;
  }
}
