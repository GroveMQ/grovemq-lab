#!/usr/bin/env node
/**
 * GroveMQ A2A over MQTT - live-cluster test suite.
 *
 * The Go contract tests in the GroveMQ repository already cover the wire
 * format against an in-process broker. This suite covers the behaviours that
 * only show up against a real deployment: hook wiring, ACL/identity checks,
 * shared-subscription distribution, registry status transitions and the HTTP
 * gateway error surface.
 *
 * Cases:
 *   workpool   $share work pool delivers every request exactly once
 *   identity   a client may only register its own Agent Card
 *   oversize   cards above max_card_size are rejected
 *   validate   schema-invalid cards are rejected under strict validation
 *   offline    a clean disconnect flips the registry status to offline
 *   gateway    HTTP JSON-RPC gateway error surface
 *
 * Usage:
 *   node tools/a2a-suite.mjs                       # every case
 *   node tools/a2a-suite.mjs --case=workpool,identity
 *   node tools/a2a-suite.mjs --list
 *
 * Options are the same as a2a-p0-smoke.mjs (--broker, --admin, --user, --pass,
 * --timeout) plus --case and --list.
 */

import {
  ARTIFACT_SUFFIX,
  CONTENT_TYPE,
  DISCOVERY_PREFIX,
  REQUEST_SUFFIX,
  SHARED_PREFIX,
  TOPIC_PREFIX,
  Reporter,
  adminGet,
  agentCard,
  assertEqual,
  assertTrue,
  closeAll,
  collectMessages,
  color,
  connect,
  findAgent,
  gatewayCall,
  messageSendRequest,
  pollAgents,
  publishExpectingRejection,
  resolveConfig,
  sleep,
} from './a2a-lib.mjs';

const CFG = resolveConfig();
const RUN = Date.now().toString(36);
const clients = [];
const cleanups = [];

/* ------------------------------------------------------------- test helper */

/** Connect as the agent address, publish its card and keep the client open. */
async function registerAgent(address, overrides = {}, { retain = true } = {}) {
  const client = await connect(CFG, address);
  clients.push(client);
  const card = agentCard(CFG, address, overrides);
  const ack = await client.publishAsync(`${DISCOVERY_PREFIX}${address}`, Buffer.from(JSON.stringify(card)), {
    qos: 1,
    retain,
  });
  return { client, card, ack };
}

/** Publish an empty retained payload so the card does not leak into later runs. */
function scheduleUnregister(address) {
  cleanups.push(async () => {
    try {
      const client = await connect(CFG, address);
      await client.publishAsync(`${DISCOVERY_PREFIX}${address}`, Buffer.alloc(0), { qos: 1, retain: true });
      await client.endAsync();
    } catch {
      /* best effort */
    }
  });
}

/** Small assertion wrapper so a case reports which sub-check failed. */
function check(label, fn) {
  try {
    fn();
  } catch (err) {
    throw new Error(`${label}: ${err.message}`);
  }
}

async function checkAsync(label, fn) {
  try {
    return await fn();
  } catch (err) {
    throw new Error(`${label}: ${err.message}`);
  }
}

/* ---------------------------------------------------------------- the cases */

const CASES = {
  /* ---------------------------------------------------------------- workpool */
  workpool: {
    title: 'shared work pool ($share)',
    async run() {
      const address = `lab/pool/worker-${RUN}`;
      const requestTopic = `${TOPIC_PREFIX}${address}${REQUEST_SUFFIX}`;
      const group = 'labpool';
      scheduleUnregister(address);

      // The registrant owns the address but stays out of the request topic so
      // it cannot consume a share of the work.
      await registerAgent(address);
      const registered = await pollAgents(CFG, (agents) => agents.some((a) => a.address === address));
      assertTrue(registered.some((a) => a.address === address), 'agent did not register');

      const WORKERS = 3;
      const TASKS = 9;
      const workers = [];
      for (let i = 1; i <= WORKERS; i += 1) {
        const worker = await connect(CFG, `lab-pool-${i}-${RUN}`);
        clients.push(worker);
        await worker.subscribeAsync(`${SHARED_PREFIX}${group}/${requestTopic}`, { qos: 1 });
        workers.push(worker);
      }

      // Start collecting before publishing, otherwise the first messages race
      // the listeners.
      const collectors = workers.map((w) => collectMessages(w, (t) => t === requestTopic, { ms: CFG.timeout }));
      const caller = await connect(CFG, `lab-pool-caller-${RUN}`);
      clients.push(caller);
      // The broker validates A2A task requests on the request topic, so every
      // message must be a well-formed JSON-RPC envelope.
      for (let i = 0; i < TASKS; i += 1) {
        await caller.publishAsync(requestTopic, Buffer.from(JSON.stringify(messageSendRequest(`pool-${RUN}-${i}`, `task ${i}`))), {
          qos: 1,
        });
      }
      const batches = await Promise.all(collectors);

      const counts = batches.map((b) => b.length);
      const ids = batches.flat().map((m) => JSON.parse(m.payload.toString()).id);
      const total = ids.length;
      const unique = new Set(ids).size;

      check(`delivery count (per worker: ${counts.join('/')})`, () => {
        assertEqual(total, TASKS, 'total requests delivered');
      });
      check('no duplicate delivery', () => {
        assertEqual(unique, TASKS, 'unique requests delivered');
      });
      const idle = counts.filter((c) => c === 0).length;
      return `$share/${group} spread ${TASKS} requests over ${WORKERS} workers (${counts.join('/')})${idle ? `, ${idle} worker(s) idle` : ''}`;
    },
  },

  /* ---------------------------------------------------------------- identity */
  identity: {
    title: 'discovery identity binding',
    async run() {
      const address = `lab/identity/victim-${RUN}`;
      scheduleUnregister(address);

      const intruder = await connect(CFG, `lab-intruder-${RUN}`);
      clients.push(intruder);
      const result = await publishExpectingRejection(
        intruder,
        `${DISCOVERY_PREFIX}${address}`,
        Buffer.from(JSON.stringify(agentCard(CFG, address))),
        { qos: 1, retain: true },
      );

      const reason = result.reasonCode;
      check(`PUBACK reason (got 0x${reason.toString(16)})`, () => {
        assertTrue(result.rejected, 'expected the broker to reject a foreign discovery publish');
        assertTrue(reason >= 0x80, `expected a rejection reason code, got 0x${reason.toString(16)}`);
      });

      await sleep(200);
      const entry = await findAgent(CFG, address);
      check('registry stays empty', () => {
        assertTrue(!entry, `registry indexed ${address} even though the Client ID did not match`);
      });
      return `foreign Client ID rejected with PUBACK 0x${reason.toString(16)}, card not indexed`;
    },
  },

  /* ---------------------------------------------------------------- oversize */
  oversize: {
    title: 'max_card_size enforcement',
    async run() {
      const address = `lab/size/agent-${RUN}`;
      scheduleUnregister(address);
      const before = await adminGet(CFG, '/api/v5/a2a/stats');

      const client = await connect(CFG, address);
      clients.push(client);
      // 66 KB payload against the 64 KB default max_card_size.
      const oversized = Buffer.alloc(66 * 1024, 0x61);
      const result = await publishExpectingRejection(client, `${DISCOVERY_PREFIX}${address}`, oversized, {
        qos: 1,
        retain: true,
      });
      const reason = result.reasonCode;

      check(`PUBACK reason (got 0x${reason.toString(16)})`, () => {
        assertTrue(result.rejected, 'expected the broker to reject an oversized card');
        assertTrue(reason >= 0x80, `expected a rejection reason code, got 0x${reason.toString(16)}`);
      });

      await sleep(200);
      const entry = await findAgent(CFG, address);
      check('registry stays empty', () => assertTrue(!entry, 'oversized card was indexed'));

      const after = await adminGet(CFG, '/api/v5/a2a/stats');
      check('rejected_by_size counter', () => {
        assertTrue(
          (after.rejected_by_size || 0) > (before.rejected_by_size || 0),
          `rejected_by_size did not increase (${before.rejected_by_size} -> ${after.rejected_by_size})`,
        );
      });
      return `66 KB card rejected with PUBACK 0x${reason.toString(16)}, rejected_by_size ${before.rejected_by_size} -> ${after.rejected_by_size}`;
    },
  },

  /* ---------------------------------------------------------------- validate */
  validate: {
    title: 'strict schema validation',
    async run() {
      const address = `lab/schema/agent-${RUN}`;
      scheduleUnregister(address);
      const before = await adminGet(CFG, '/api/v5/a2a/stats');

      const client = await connect(CFG, address);
      clients.push(client);
      // Drop the required skills array; strict validation must refuse it.
      const broken = agentCard(CFG, address);
      delete broken.skills;
      const result = await publishExpectingRejection(
        client,
        `${DISCOVERY_PREFIX}${address}`,
        Buffer.from(JSON.stringify(broken)),
        { qos: 1, retain: true },
      );
      const reason = result.reasonCode;

      check(`PUBACK reason (got 0x${reason.toString(16)})`, () => {
        assertTrue(result.rejected, 'expected the broker to reject a schema-invalid card');
        assertTrue(reason >= 0x80, `expected a rejection reason code, got 0x${reason.toString(16)}`);
      });
      await sleep(200);
      check('registry stays empty', async () => {
        const entry = await findAgent(CFG, address);
        assertTrue(!entry, 'schema-invalid card was indexed');
      });

      const after = await adminGet(CFG, '/api/v5/a2a/stats');
      check('validation_failures counter', () => {
        assertTrue(
          (after.validation_failures || 0) > (before.validation_failures || 0),
          `validation_failures did not increase (${before.validation_failures} -> ${after.validation_failures})`,
        );
      });
      return `card without skills rejected with PUBACK 0x${reason.toString(16)}, validation_failures ${before.validation_failures} -> ${after.validation_failures}`;
    },
  },

  /* ----------------------------------------------------------------- offline */
  offline: {
    title: 'registry status transition',
    async run() {
      const address = `lab/status/agent-${RUN}`;
      scheduleUnregister(address);

      const { client } = await registerAgent(address);
      const online = await pollAgents(CFG, (agents) => {
        const e = agents.find((a) => a.address === address);
        return e?.status === 'online';
      });
      const onlineEntry = online.find((a) => a.address === address);
      check('status after registering while connected', () => {
        assertEqual(onlineEntry?.status, 'online', 'registry status');
      });

      await client.endAsync();
      const offline = await pollAgents(CFG, (agents) => {
        const e = agents.find((a) => a.address === address);
        return !e || e.status === 'offline';
      });
      const offlineEntry = offline.find((a) => a.address === address);
      check('status after a clean disconnect', () => {
        assertTrue(Boolean(offlineEntry), 'card disappeared instead of flipping to offline');
        assertEqual(offlineEntry.status, 'offline', 'registry status');
      });
      return `status online -> offline after DISCONNECT (source=${offlineEntry.status_source})`;
    },
  },

  /* ----------------------------------------------------------------- gateway */
  gateway: {
    title: 'HTTP gateway error surface',
    async run() {
      const notes = [];
      const address = `lab/gw/agent-${RUN}`;

      // 1. Malformed agent address must be rejected before anything is published.
      const badAddress = await checkAsync('invalid address', async () => {
        const r = await gatewayCall(CFG, 'not-an-address', { jsonrpc: '2.0', id: 'g1', method: 'message/send', params: {} });
        assertEqual(r.status, 400, 'HTTP status');
        assertTrue(Boolean(r.body?.error), 'expected a JSON-RPC error body');
        return r;
      });
      notes.push(`invalid address -> 400 ${badAddress.body.error?.message || badAddress.body.error?.data || ''}`.trim());

      // 2. Unsupported A2A-Version is a semantic error carried in a 200 body.
      const badVersion = await checkAsync('unsupported A2A-Version', async () => {
        const r = await gatewayCall(
          CFG,
          address,
          { jsonrpc: '2.0', id: 'g2', method: 'message/send', params: {} },
          { headers: { 'A2A-Version': '9.9' } },
        );
        assertEqual(r.status, 200, 'HTTP status');
        assertTrue(Boolean(r.body?.error), 'expected a JSON-RPC error body');
        return r;
      });
      notes.push(`A2A-Version 9.9 -> ${badVersion.body.error.code} ${badVersion.body.error.message || ''}`.trim());

      // 3. Unknown JSON-RPC method.
      const badMethod = await checkAsync('unknown method', async () => {
        const r = await gatewayCall(CFG, address, { jsonrpc: '2.0', id: 'g3', method: 'foo/bar', params: {} });
        assertEqual(r.status, 200, 'HTTP status');
        assertTrue(Boolean(r.body?.error), 'expected a JSON-RPC error body');
        return r;
      });
      notes.push(`method foo/bar -> ${badMethod.body.error.code} ${badMethod.body.error.message || ''}`.trim());

      // 4. Unparseable body.
      const badJson = await checkAsync('malformed body', async () => {
        const r = await gatewayCall(CFG, address, '{not json');
        assertEqual(r.status, 400, 'HTTP status');
        assertTrue(Boolean(r.body?.error), 'expected a JSON-RPC error body');
        return r;
      });
      notes.push(`malformed body -> 400`);

      // 5. Registered address with no live responder: the gateway must time out
      //    with a semantic error instead of hanging or returning a Task.
      const { client } = await registerAgent(address);
      scheduleUnregister(address);
      await pollAgents(CFG, (agents) => agents.some((a) => a.address === address));
      const noResponder = await checkAsync('no live responder', async () => {
        const r = await gatewayCall(
          CFG,
          address,
          { jsonrpc: '2.0', id: 'g4', method: 'message/send', params: { message: { messageId: 'm-gw', role: 'ROLE_USER', parts: [{ text: 'hi' }] } } },
          { timeoutMs: CFG.timeout * 3 },
        );
        assertTrue(Boolean(r.body?.error), `expected a JSON-RPC error, got status ${r.status} body ${r.text.slice(0, 120)}`);
        return r;
      });
      notes.push(`no responder -> ${noResponder.body.error.code} ${noResponder.body.error.message || ''}`.trim());
      await client.endAsync();

      return notes.join(' | ');
    },
  },
};

/* ------------------------------------------------------------------- runner */

function selectedCases() {
  const raw = CFG.args.case || process.env.GROVEMQ_A2A_CASE || 'all';
  if (raw === 'all') return Object.keys(CASES);
  const names = raw.split(',').map((s) => s.trim()).filter(Boolean);
  const unknown = names.filter((n) => !CASES[n]);
  if (unknown.length) {
    console.error(color.red(`unknown case(s): ${unknown.join(', ')}`));
    console.error(`available: ${Object.keys(CASES).join(', ')}, all`);
    process.exit(2);
  }
  return names;
}

async function main() {
  if (CFG.args.list) {
    for (const [name, c] of Object.entries(CASES)) console.log(`${name.padEnd(10)} ${c.title}`);
    return 0;
  }

  const names = selectedCases();
  const reporter = new Reporter(names.length);

  console.log(color.bold('\nGroveMQ A2A over MQTT - live cluster suite'));
  console.log(`  broker  ${color.cyan(CFG.broker)}`);
  console.log(`  admin   ${color.cyan(CFG.admin)}`);
  console.log(`  cases   ${color.cyan(names.join(', '))}`);
  console.log('');

  const stats = await adminGet(CFG, '/api/v5/a2a/stats');
  assertTrue(stats.enabled === true, 'A2A registry is not enabled (set broker.a2a_registry.enabled: true)');

  let index = 0;
  for (const name of names) {
    index += 1;
    const testCase = CASES[name];
    reporter.begin(index, `${name} - ${testCase.title}`);
    try {
      const note = await testCase.run();
      reporter.pass(note);
    } catch (err) {
      reporter.fail(String(err?.message || err));
    }
  }
  return reporter.summary('A2A live suite');
}

let exitCode = 1;
try {
  exitCode = await main();
} catch (err) {
  console.log(color.red(`\n  ERROR  ${err?.message || err}`));
  exitCode = 1;
} finally {
  for (const fn of cleanups) await fn();
  await closeAll(clients);
}

process.exit(exitCode);
