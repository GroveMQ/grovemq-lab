#!/usr/bin/env node
/**
 * GroveMQ A2A over MQTT - P0 minimal closed loop smoke test.
 *
 * Proves that the whole A2A path works against a live GroveMQ node:
 *
 *   1. preflight: the A2A registry is enabled
 *   2. an agent connects with Client ID == its three-part address
 *   3. the agent publishes an Agent Card to $a2a/v1/discovery/{org}/{unit}/{agent}
 *      with QoS 1 + RETAIN, and the Registry indexes it
 *   4. a third party discovers the agent from the retained card
 *   5. a caller sends a JSON-RPC message/send to .../requests carrying MQTT v5
 *      Response Topic + Correlation Data
 *   6. the agent answers with a COMPLETED Task that carries an Artifact
 *   7. the same task also works through the HTTP JSON-RPC gateway (optional)
 *   8. the agent unregisters by clearing the retained card
 *
 * Usage:
 *   npm install                       # once, installs mqtt
 *   node tools/a2a-p0-smoke.mjs
 *
 * Options (flags or env vars):
 *   --broker=mqtt://127.0.0.1:1883    GROVEMQ_A2A_BROKER
 *   --admin=http://127.0.0.1:18083    GROVEMQ_ADMIN_URL
 *   --user=admin                      GROVEMQ_ADMIN_USER
 *   --pass=public                     GROVEMQ_ADMIN_PASS
 *   --agent=acme/weather/agent-1      GROVEMQ_A2A_AGENT
 *   --skip-gateway                    GROVEMQ_A2A_SKIP_GATEWAY=1
 *   --strict-content-type             GROVEMQ_A2A_STRICT_CONTENT_TYPE=1
 *   --timeout=5000                    GROVEMQ_A2A_TIMEOUT_MS
 *
 * Exit code is 0 only when every step passes.
 */

import {
  CONTENT_TYPE,
  DISCOVERY_PREFIX,
  REQUEST_SUFFIX,
  TOPIC_PREFIX,
  Reporter,
  adminGet,
  agentCard,
  assertEqual,
  assertTrue,
  closeAll,
  color,
  completedTask,
  connect,
  gatewayCall,
  messageSendRequest,
  pollAgents,
  publishTaskRequest,
  resolveConfig,
  taskResponse,
  waitForEvent,
  waitForMessage,
} from './a2a-lib.mjs';

const CFG = resolveConfig();
const reporter = new Reporter(8);
const clients = [];

const requestTopic = `${TOPIC_PREFIX}${CFG.agent}${REQUEST_SUFFIX}`;
const discoveryTopic = `${DISCOVERY_PREFIX}${CFG.agent}`;
// Reply topics live outside the reserved $a2a/ tree: the A2A hooks only inspect
// discovery and request topics, so an ordinary topic keeps the caller neutral.
const replyTopic = 'grovemq-lab/a2a-p0/replies';

async function main() {
  console.log(color.bold('\nGroveMQ A2A over MQTT - P0 closed loop smoke test'));
  console.log(`  broker  ${color.cyan(CFG.broker)}`);
  console.log(`  admin   ${color.cyan(CFG.admin)}`);
  console.log(`  agent   ${color.cyan(CFG.agent)}`);
  const gatewayLine = CFG.args['skip-gateway'] ? color.dim('skipped') : color.cyan(`${CFG.admin}/a2a/v1/${CFG.agent}`);
  console.log(`  gateway ${gatewayLine}`);
  console.log('');

  /* --- 1. preflight ------------------------------------------------------ */
  reporter.begin(1, 'preflight');
  const stats = await adminGet(CFG, '/api/v5/a2a/stats');
  assertTrue(stats.enabled === true, 'A2A registry is not enabled on this node (set broker.a2a_registry.enabled: true)');
  reporter.pass(`registry enabled, ${stats.registered} agent(s) registered, ${stats.online} online`);

  /* --- 2. agent connects ------------------------------------------------- */
  reporter.begin(2, 'agent connect');
  const agent = await connect(CFG, CFG.agent);
  clients.push(agent);
  const granted = await agent.subscribeAsync(requestTopic, { qos: 1 });
  assertEqual(granted[0]?.qos, 1, 'request topic subscription QoS');
  reporter.pass(`CONNACK 0x00, clientId == ${CFG.agent}, subscribed ${requestTopic}`);

  /* --- 3. register card -------------------------------------------------- */
  reporter.begin(3, 'register agent card');
  const card = agentCard(CFG, CFG.agent);
  const cardBytes = Buffer.from(JSON.stringify(card));
  const cardAck = await agent.publishAsync(discoveryTopic, cardBytes, {
    qos: 1,
    retain: true,
    properties: { contentType: 'application/json', payloadFormatIndicator: true },
  });
  assertEqual(cardAck?.reasonCode ?? 0, 0, 'discovery PUBACK reason code');

  const list = await pollAgents(CFG, (agents) => agents.some((a) => a.address === CFG.agent));
  const entry = list.find((a) => a.address === CFG.agent);
  assertTrue(Boolean(entry), `registry does not list ${CFG.agent} after publishing the card`);
  assertEqual(entry.status, 'online', 'registry status for a connected agent');
  assertEqual(entry.card?.name, card.name, 'registry card name');
  reporter.pass(`PUBACK 0x00, ${cardBytes.length}B card, registry status=${entry.status}`);

  /* --- 4. discover from the retained card -------------------------------- */
  reporter.begin(4, 'discover agent');
  const observer = await connect(CFG, `p0-observer-${Date.now()}`);
  clients.push(observer);
  const discovery = waitForMessage(observer, (t) => t === discoveryTopic, CFG.timeout);
  await observer.subscribeAsync(`${DISCOVERY_PREFIX}#`, { qos: 1 });
  const discovered = await discovery;
  assertEqual(discovered.packet.retain, true, 'discovery message RETAIN flag');
  const discoveredCard = JSON.parse(discovered.payload.toString());
  assertEqual(discoveredCard.skills?.[0]?.id, 'forecast', 'discovered skill id');
  reporter.pass(`retained card replayed to a fresh subscriber, skill="${discoveredCard.skills[0].id}"`);

  /* --- 5. send a task over MQTT ------------------------------------------ */
  reporter.begin(5, 'send task over MQTT');
  const rpcId = `p0-${Date.now()}`;
  const caller = await connect(CFG, `p0-caller-${Date.now()}`);
  clients.push(caller);
  await caller.subscribeAsync(replyTopic, { qos: 1 });

  // Register the agent-side listener before the request goes out, otherwise a
  // fast reply could arrive before the next step starts listening.
  const inboundPromise = waitForEvent(agent, 'message', CFG.timeout);
  const { ack, reply } = await publishTaskRequest(CFG, caller, {
    address: CFG.agent,
    replyTopic,
    request: messageSendRequest(rpcId),
  });
  assertEqual(ack?.reasonCode ?? 0, 0, 'request PUBACK reason code');
  reporter.pass(`PUBACK 0x00, request routed to ${requestTopic} with Response Topic + Correlation Data`);

  /* --- 6. agent answers, caller verifies the Task ------------------------- */
  reporter.begin(6, 'receive completed task');
  const [inTopic, inPayload, inPacket] = await inboundPromise;
  assertEqual(inTopic, requestTopic, 'request topic delivered to the agent');
  const inRequest = JSON.parse(inPayload.toString());
  assertEqual(inRequest.method, 'message/send', 'JSON-RPC method');

  const task = completedTask(`task-${rpcId}`);
  await agent.publishAsync(inPacket.properties.responseTopic, Buffer.from(JSON.stringify(taskResponse(inRequest.id, task))), {
    qos: 1,
    properties: {
      contentType: CONTENT_TYPE,
      correlationData: inPacket.properties.correlationData,
      userProperties: { 'a2a-status': task.status.state, 'a2a-status-source': 'agent' },
    },
  });

  const inboundReply = await reply;
  const rpc = JSON.parse(inboundReply.payload.toString());
  assertEqual(String(rpc.jsonrpc), '2.0', 'response jsonrpc version');
  assertEqual(String(rpc.id), rpcId, 'response id echo');
  assertTrue(!rpc.error, `response carried an error: ${JSON.stringify(rpc.error)}`);
  assertEqual(rpc.result?.status?.state, 'COMPLETED', 'task state');
  assertEqual(rpc.result?.artifacts?.[0]?.parts?.[0]?.text, 'Shanghai: 24C, clear skies', 'artifact text');

  const note = `correlated reply, state=${rpc.result.status.state}, artifact="${rpc.result.artifacts[0].parts[0].text}"`;
  // MQTT 5 Content Type is part of the A2A over MQTT response contract, but the
  // broker's internal session.Publish message does not carry it yet, so it is
  // reported as a known gap instead of a hard failure. Pass --strict-content-type
  // to make it fatal once the broker forwards it.
  const replyContentType = inboundReply.packet.properties?.contentType;
  if (replyContentType === CONTENT_TYPE) {
    reporter.pass(note);
  } else if (CFG.strictContentType) {
    throw new Error(`response Content Type: expected ${CONTENT_TYPE}, got ${JSON.stringify(replyContentType)}`);
  } else {
    reporter.warn(note);
    console.log(color.dim('         known gap: broker drops MQTT 5 Content Type on forward (session.Publish has no ContentType field)'));
  }

  /* --- 7. same task through the HTTP JSON-RPC gateway --------------------- */
  reporter.begin(7, 'HTTP gateway');
  if (CFG.args['skip-gateway']) {
    reporter.skip('--skip-gateway');
  } else {
    const httpRpcId = `p0-http-${Date.now()}`;
    const responder = (async () => {
      const [topic, payload, packet] = await waitForEvent(agent, 'message', CFG.timeout * 2);
      const req = JSON.parse(payload.toString());
      const httpTask = completedTask(`task-${httpRpcId}`);
      await agent.publishAsync(packet.properties.responseTopic, Buffer.from(JSON.stringify(taskResponse(req.id, httpTask))), {
        qos: 1,
        properties: { contentType: CONTENT_TYPE, correlationData: packet.properties.correlationData },
      });
      return topic;
    })();

    const { status, body, text } = await gatewayCall(CFG, CFG.agent, messageSendRequest(httpRpcId));
    const routed = await responder;
    assertEqual(status, 200, `gateway HTTP status (body: ${text.slice(0, 200)})`);
    assertTrue(!body?.error, `gateway returned an error: ${JSON.stringify(body?.error)}`);
    assertEqual(body.result?.status?.state, 'COMPLETED', 'gateway task state');
    assertEqual(body.result?.artifacts?.[0]?.parts?.[0]?.text, 'Shanghai: 24C, clear skies', 'gateway artifact text');
    reporter.pass(`POST ${CFG.admin}/a2a/v1/${CFG.agent} -> 200, bridged to ${routed}`);
  }

  /* --- 8. unregister ----------------------------------------------------- */
  reporter.begin(8, 'unregister agent');
  const clearAck = await agent.publishAsync(discoveryTopic, Buffer.alloc(0), { qos: 1, retain: true });
  assertEqual(clearAck?.reasonCode ?? 0, 0, 'retained clear PUBACK reason code');
  const remaining = await pollAgents(CFG, (agents) => !agents.some((a) => a.address === CFG.agent));
  assertTrue(!remaining.some((a) => a.address === CFG.agent), `registry still lists ${CFG.agent} after the retained card was cleared`);
  reporter.pass('empty retained publish removed the agent from the registry');
}

let exitCode = 1;
try {
  await main();
  exitCode = reporter.summary('A2A P0 closed loop');
} catch (err) {
  reporter.error(err);
  if (reporter.step === 'preflight') {
    console.log(color.yellow('  hint   A2A needs broker.a2a_registry.enabled and broker.a2a_gateway.enabled in the node config;'));
    console.log(color.yellow('         the admin API uses the dashboard credentials (default admin/public).'));
  }
  exitCode = reporter.summary('A2A P0 closed loop') || 1;
} finally {
  await closeAll(clients);
}

process.exit(exitCode);
