(function () {
  const L = (window.Lab = window.Lab || {});
  const u = L.utils;

  const PREFIX = '$a2a/v1/';
  const DISCOVERY = '$a2a/v1/discovery/';
  const REQUESTS = '/requests';
  const CONTENT_TYPE = 'application/a2a+json';
  const A2A_VERSION = '1.0';
  const STORE_KEY = 'a2a';

  const S = {
    console: null,          // 发现 + 调用共用的一条连接
    agent: null,            // { client, address, mode }
    workers: [],            // 工作池 worker
    cards: new Map(),       // address -> { card, retain, at }
    tasks: new Map(),       // 模拟 Agent 已产生的任务
    handled: 0,
    logLines: []
  };

  /* ------------------------------------------------------------ 小工具 */

  const val = (sel) => { const el = u.$(sel); return el ? String(el.value).trim() : ''; };

  function setBadge(sel, kind, text) {
    const el = u.$(sel);
    if (!el) return;
    el.className = 'badge ' + (kind || 'gray');
    el.innerHTML = (kind === 'green' || kind === 'amber' || kind === 'red' ? '<i class="dot ' + kind + '"></i>' : '') + u.escapeHtml(text);
  }

  function log(kind, message) {
    const line = { at: u.now(), kind: kind || 'info', message: String(message) };
    S.logLines.push(line);
    if (S.logLines.length > 200) S.logLines.shift();
    renderLog();
  }

  function renderLog() {
    const box = u.$('#a2aLog');
    if (!box) return;
    if (!S.logLines.length) { box.innerHTML = '等待操作…'; return; }
    box.innerHTML = S.logLines.map((l) => {
      const cls = l.kind === 'ok' ? 'ok' : l.kind === 'warn' ? 'warn' : l.kind === 'err' ? 'err' : '';
      return '<div class="log-line ' + cls + '"><span class="lt">' + u.escapeHtml(l.at) + '</span><span class="lm">' + u.escapeHtml(l.message) + '</span></div>';
    }).join('');
    box.scrollTop = box.scrollHeight;
  }

  function decode(value) {
    if (value == null) return '';
    if (typeof value === 'string') return value;
    try { return u.decodePayload(value); } catch (e) { return String(value); }
  }

  function encode(text) {
    return new TextEncoder().encode(String(text));
  }

  function connId(prefix) {
    return prefix + '-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 6);
  }

  function waitForMessage(client, matcher, timeoutMs) {
    return new Promise((resolve, reject) => {
      let done = false;
      function cleanup() {
        clearTimeout(timer);
        client.removeListener('message', onMessage);
      }
      function onMessage(topic, payload, packet) {
        if (done) return;
        let hit = false;
        try { hit = matcher(topic, payload, packet); } catch (e) { hit = false; }
        if (!hit) return;
        done = true;
        cleanup();
        resolve({ topic: topic, payload: payload, packet: packet });
      }
      const timer = setTimeout(() => {
        if (done) return;
        done = true;
        cleanup();
        reject(new Error('等待响应超时（' + timeoutMs + 'ms）'));
      }, timeoutMs);
      client.on('message', onMessage);
    });
  }

  function publish(client, topic, payload, options) {
    return new Promise((resolve, reject) => {
      client.publish(topic, payload, options || {}, (err) => {
        if (err) reject(err); else resolve();
      });
    });
  }

  function subscribe(client, filter, qos) {
    return new Promise((resolve, reject) => {
      client.subscribe(filter, { qos: qos == null ? 1 : qos }, (err, granted) => {
        if (err) { reject(err); return; }
        const failed = (granted || []).filter((g) => g && g.qos >= 0x80);
        if (failed.length) { reject(new Error('订阅被拒绝：' + filter)); return; }
        resolve(granted);
      });
    });
  }

  /* ------------------------------------------------------------ 连接管理 */

  function clientOptions(id) {
    const options = {
      clientId: id,
      protocolVersion: 5,
      clean: true,
      keepalive: 30,
      reconnectPeriod: 0,
      connectTimeout: 10000
    };
    const user = val('#a2aUser');
    const pass = u.$('#a2aPass') ? u.$('#a2aPass').value : '';
    if (user) options.username = user;
    if (pass) options.password = pass;
    return options;
  }

  function openClient(id) {
    const url = val('#a2aUrl');
    if (!url) return Promise.reject(new Error('请填写 Broker 地址'));
    return new Promise((resolve, reject) => {
      let settled = false;
      const client = window.mqtt.connect(url, clientOptions(id));
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        try { client.end(true); } catch (e) {}
        reject(new Error('连接超时（10s），请检查 WebSocket 地址与 Broker 配置'));
      }, 11000);
      client.once('connect', () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        client.removeListener('error', onError);
        resolve(client);
      });
      function onError(err) {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        try { client.end(true); } catch (e) {}
        reject(err);
      }
      client.once('error', onError);
    });
  }

  function closeClient(client) {
    if (!client) return;
    try { client.removeAllListeners(); } catch (e) {}
    try { client.end(true); } catch (e) {}
  }

  async function ensureConsole() {
    if (S.console && S.console.connected) return S.console;
    const client = await openClient(connId('lab-a2a-console'));
    S.console = client;
    client.on('close', () => {
      if (S.console === client) {
        S.console = null;
        setBadge('#a2aBrokerBadge', 'amber', '未连接');
        setBadge('#a2aConnState', 'gray', '未连接');
        const btn = u.$('#btnA2aConnect');
        if (btn) btn.textContent = '连接 Broker';
      }
    });
    setBadge('#a2aBrokerBadge', 'green', '已连接');
    setBadge('#a2aConnState', 'green', '已连接');
    const connectBtn = u.$('#btnA2aConnect');
    if (connectBtn) connectBtn.textContent = '重新连接';
    log('ok', '已连接 ' + val('#a2aUrl') + '（' + client.options.clientId + '）');
    await attachDiscovery(client);
    return client;
  }

  async function attachDiscovery(client) {
    client.on('message', onDiscoveryMessage);
    try {
      await subscribe(client, DISCOVERY + '#', 1);
      log('ok', '已订阅 ' + DISCOVERY + '#');
    } catch (err) {
      log('err', '订阅发现主题失败：' + err.message);
    }
  }

  function onDiscoveryMessage(topic, payload, packet) {
    if (topic.indexOf(DISCOVERY) !== 0) return;
    const address = topic.slice(DISCOVERY.length);
    if (!payload || !payload.length) {
      S.cards.delete(address);
      renderDiscovery();
      log('info', '卡片已注销：' + address);
      return;
    }
    let card = null;
    try { card = JSON.parse(decode(payload)); } catch (e) { return; }
    S.cards.set(address, { card: card, retain: !!(packet && packet.retain), at: Date.now() });
    renderDiscovery();
    log('ok', '发现 Agent：' + address + '（' + (card.name || '未命名') + '）');
  }

  /* ------------------------------------------------------------ 发现列表 */

  function renderDiscovery() {
    const body = u.$('#a2aDiscoveryBody');
    const count = u.$('#a2aCardCount');
    if (count) count.textContent = S.cards.size + ' 个';
    if (!body) return;
    if (!S.cards.size) {
      body.innerHTML = '<tr><td colspan="6"><div class="empty">还没有发现任何 Agent。启动模拟 Agent，或让真实 Agent 发布它的 Agent Card。</div></td></tr>';
      return;
    }
    const rows = Array.from(S.cards.entries()).sort((a, b) => a[0].localeCompare(b[0]));
    body.innerHTML = rows.map(([address, entry]) => {
      const card = entry.card || {};
      const skills = Array.isArray(card.skills) ? card.skills.map((s) => s.id || s.name).filter(Boolean) : [];
      return '<tr><td class="mono">' + u.escapeHtml(address) + '</td>' +
        '<td>' + u.escapeHtml(card.name || '—') + '</td>' +
        '<td class="mono">' + u.escapeHtml(card.version || '—') + '</td>' +
        '<td class="ellipsis">' + u.escapeHtml(skills.join(', ') || '—') + '</td>' +
        '<td><span class="badge ' + (entry.retain ? 'blue' : 'gray') + '">' + (entry.retain ? 'RETAIN' : 'LIVE') + '</span></td>' +
        '<td><button class="btn sm" data-fill="' + u.escapeHtml(address) + '">填入</button></td></tr>';
    }).join('');
    u.$$('[data-fill]', body).forEach((btn) => {
      btn.onclick = () => {
        u.$('#a2aCallAddr').value = btn.dataset.fill;
        u.$('#a2aPoolAddr').value = btn.dataset.fill;
        u.toast('已填入目标地址：' + btn.dataset.fill);
      };
    });
  }

  /* --------------------------------------------------------- Agent 模拟器 */

  function buildCard(address) {
    const parts = String(address).split('/');
    const host = val('#a2aUrl').replace(/^wss?:\/\//i, '').replace(/\/.*$/, '');
    const endpoint = 'mqtt://' + host + '/' + address;
    return {
      name: 'Lab Agent ' + parts[2],
      description: 'GroveMQ Lab 浏览器内置的 A2A 模拟 Agent，用于验证注册、发现与任务闭环。',
      version: '1.0.0',
      url: endpoint,
      supportedInterfaces: [{ url: endpoint, protocolBinding: 'A2A-over-MQTT', protocolVersion: A2A_VERSION }],
      capabilities: { streaming: true, pushNotifications: false },
      defaultInputModes: ['text/plain'],
      defaultOutputModes: ['text/plain'],
      skills: [{ id: 'echo', name: 'Echo', description: '回显请求并返回固定 Artifact。', tags: ['lab', 'echo'] }],
      metadata: { org: parts[0], unit: parts[1], agent: parts[2], source: 'grovemq-lab' }
    };
  }

  function validAddress(address) {
    const parts = String(address || '').split('/');
    if (parts.length !== 3) return false;
    return parts.every((p) => /^[A-Za-z0-9._-]+$/.test(p));
  }

  async function startAgent() {
    const address = val('#a2aAgentAddr');
    if (!validAddress(address)) {
      u.toast('Agent 地址必须是 org/unit/agent，且每段只含字母数字 . _ -', 'error');
      return;
    }
    if (S.agent) {
      u.toast('Agent 已在运行，请先注销', 'error');
      return;
    }
    const btn = u.$('#btnA2aStartAgent');
    btn.disabled = true;
    try {
      const client = await openClient(address);
      S.agent = { client: client, address: address };
      const card = buildCard(address);
      u.$('#a2aCardPreview').textContent = JSON.stringify(card, null, 2);

      await publish(client, DISCOVERY + address, JSON.stringify(card), { qos: 1, retain: true });
      log('ok', '已发布 Agent Card 到 ' + DISCOVERY + address);

      client.on('message', onAgentRequest);
      await subscribe(client, PREFIX + address + REQUESTS, 1);
      log('ok', '已订阅 ' + PREFIX + address + REQUESTS);

      setBadge('#a2aAgentBadge', 'green', '运行中');
      u.$('#a2aAgentStat').textContent = '已处理 0 个任务';
      u.toast('Agent 已启动：' + address);
    } catch (err) {
      S.agent = null;
      setBadge('#a2aAgentBadge', 'red', '启动失败');
      log('err', '启动 Agent 失败：' + err.message);
      u.toast('启动失败：' + err.message, 'error');
    } finally {
      btn.disabled = false;
    }
  }

  async function stopAgent() {
    if (!S.agent) { u.toast('Agent 未运行'); return; }
    const agent = S.agent;
    S.agent = null;
    try {
      await publish(agent.client, DISCOVERY + agent.address, new Uint8Array(0), { qos: 1, retain: true });
      log('ok', '已清空保留卡片，Agent 注销');
    } catch (err) {
      log('warn', '注销时清空保留消息失败：' + err.message);
    }
    closeClient(agent.client);
    setBadge('#a2aAgentBadge', 'gray', '未启动');
    u.toast('Agent 已注销');
  }

  function taskEnvelope(taskId, state, artifactText, extra) {
    const task = {
      id: taskId,
      contextId: 'ctx-' + taskId,
      status: { state: state, timestamp: new Date().toISOString() },
      artifacts: []
    };
    if (artifactText != null && state !== 'FAILED') {
      task.artifacts.push({
        artifactId: taskId + '-art-1',
        name: 'echo',
        description: '模拟 Agent 输出',
        parts: [{ kind: 'text', text: artifactText }]
      });
    }
    if (state === 'FAILED') {
      task.status.message = {
        messageId: taskId + '-msg',
        role: 'ROLE_AGENT',
        parts: [{ kind: 'text', text: artifactText || '模拟失败' }]
      };
    }
    return Object.assign(task, extra || {});
  }

  async function onAgentRequest(topic, payload, packet) {
    if (!S.agent) return;
    const address = S.agent.address;
    const props = (packet && packet.properties) || {};
    const text = decode(payload);
    let req = null;
    try { req = JSON.parse(text); } catch (e) {
      log('err', '收到非 JSON 请求，已忽略');
      return;
    }
    const method = String(req.method || '');
    log('in', '收到 ' + (method || '(无方法)') + ' id=' + req.id + (props.responseTopic ? ' → ' + props.responseTopic : ''));

    if (method === 'tasks/get') {
      const wanted = (req.params && req.params.id) || (req.params && req.params.taskId);
      const task = S.tasks.get(wanted);
      await replyTo(props, req.id, task
        ? { jsonrpc: '2.0', id: req.id, result: task }
        : { jsonrpc: '2.0', id: req.id, error: { code: -32001, message: 'TaskNotFound: ' + wanted } });
      return;
    }
    if (method !== 'message/send' && method !== 'message/stream') {
      await replyTo(props, req.id, { jsonrpc: '2.0', id: req.id, error: { code: -32601, message: 'unsupported method: ' + method } });
      log('warn', '方法不支持，已返回 -32601');
      return;
    }

    const mode = val('#a2aAgentMode');
    if (mode === 'silent') {
      log('warn', '当前为「不自动应答」模式，请求被丢弃（用于验证调用端超时）');
      return;
    }

    const delay = Math.max(0, Number(val('#a2aAgentDelay')) || 0);
    if (delay) await u.sleep(delay);

    const taskId = 'task-' + Date.now().toString(36);
    const artifactText = val('#a2aAgentArtifact') || 'ok';
    const state = mode === 'failed' ? 'FAILED' : 'COMPLETED';

    if (mode === 'stream') {
      await publish(S.agent.client, PREFIX + address + '/tasks/' + taskId + '/status', JSON.stringify({
        taskId: taskId, status: { state: 'WORKING', timestamp: new Date().toISOString() }
      }), { qos: 1, properties: { contentType: CONTENT_TYPE, userProperties: { 'a2a-status': 'WORKING' } } });
      await u.sleep(60);
      await publish(S.agent.client, PREFIX + address + '/tasks/' + taskId + '/artifacts', JSON.stringify({
        taskId: taskId, artifact: { artifactId: taskId + '-art-1', parts: [{ kind: 'text', text: artifactText }] }
      }), { qos: 1, properties: { contentType: CONTENT_TYPE } });
      log('ok', '已推送流式事件：WORKING → artifacts（' + taskId + '）');
    }

    const task = taskEnvelope(taskId, state, mode === 'failed' ? '模拟失败：上游依赖不可用' : artifactText);
    S.tasks.set(taskId, task);
    S.handled += 1;
    u.$('#a2aAgentStat').textContent = '已处理 ' + S.handled + ' 个任务';

    await replyTo(props, req.id, { jsonrpc: '2.0', id: req.id, result: task }, { 'a2a-status': state });
    log(state === 'COMPLETED' ? 'ok' : 'warn', '已应答 ' + taskId + '，状态 ' + state);
  }

  async function replyTo(props, rpcId, body, userProps) {
    if (!props.responseTopic) {
      log('warn', '请求未携带 Response Topic，无法回程（id=' + rpcId + '）');
      return;
    }
    if (!S.agent) return;
    const options = {
      qos: 1,
      properties: {
        contentType: CONTENT_TYPE,
        correlationData: props.correlationData,
        userProperties: Object.assign({ 'A2A-Version': A2A_VERSION }, userProps || {})
      }
    };
    await publish(S.agent.client, props.responseTopic, JSON.stringify(body), options);
  }

  /* --------------------------------------------------------------- 调用 */

  function bodyTemplate(method) {
    if (method === 'tasks/get') {
      return JSON.stringify({
        jsonrpc: '2.0',
        id: 'call-' + Date.now().toString(36),
        method: 'tasks/get',
        params: { id: 'task-xxxx' }
      }, null, 2);
    }
    return JSON.stringify({
      jsonrpc: '2.0',
      id: 'call-' + Date.now().toString(36),
      method: method || 'message/send',
      params: {
        message: {
          messageId: 'msg-' + Date.now().toString(36),
          role: 'ROLE_USER',
          parts: [{ kind: 'text', text: '上海今天天气怎么样？' }],
          metadata: { city: 'Shanghai' }
        }
      }
    }, null, 2);
  }

  function resetBody() {
    u.$('#a2aCallBody').value = bodyTemplate(val('#a2aCallMethod'));
  }

  function renderAssertions(checks) {
    const box = u.$('#a2aAssertList');
    const badge = u.$('#a2aAssertBadge');
    if (!box) return;
    const passed = checks.filter((c) => c.ok && !c.warn).length;
    const warned = checks.filter((c) => c.warn).length;
    const failed = checks.filter((c) => !c.ok && !c.warn).length;
    box.innerHTML = checks.map((c) => {
      const cls = c.warn ? 'assert warn' : (c.ok ? 'assert' : 'assert fail');
      const tick = c.warn ? '!' : (c.ok ? '✓' : '×');
      return '<div class="' + cls + '"><span class="tick">' + tick + '</span><span>' + u.escapeHtml(c.name) +
        (c.detail ? ' <span class="faint tiny">· ' + u.escapeHtml(c.detail) + '</span>' : '') + '</span></div>';
    }).join('');
    if (badge) {
      badge.className = 'badge ' + (failed ? 'red' : warned ? 'amber' : 'green');
      badge.textContent = passed + ' / ' + checks.length + ' 通过' + (warned ? '，' + warned + ' 项告警' : '');
    }
  }

  async function sendCall() {
    const address = val('#a2aCallAddr');
    if (!validAddress(address)) { u.toast('目标地址必须是 org/unit/agent', 'error'); return; }
    let body = null;
    try { body = JSON.parse(u.$('#a2aCallBody').value); } catch (e) {
      u.toast('请求体不是合法 JSON：' + e.message, 'error');
      return;
    }
    body.jsonrpc = body.jsonrpc || '2.0';
    if (!body.id) body.id = 'call-' + Date.now().toString(36);
    body.method = body.method || val('#a2aCallMethod');

    const timeout = Math.max(200, Number(val('#a2aCallTimeout')) || 5000);
    const replyTopic = 'grovemq-lab/a2a/replies/' + body.id;
    const corrText = 'corr-' + body.id;
    const corr = encode(corrText);

    const btn = u.$('#btnA2aSend');
    btn.disabled = true;
    setBadge('#a2aCallBadge', 'amber', '发送中');
    let client = null;
    const streamEvents = [];
    try {
      client = await ensureConsole();
      await subscribe(client, replyTopic, 1);

      let onStream = null;
      if (body.method === 'message/stream') {
        const filter = PREFIX + address + '/tasks/#';
        await subscribe(client, filter, 1);
        onStream = (topic) => {
          if (topic.indexOf(PREFIX + address + '/tasks/') !== 0) return;
          streamEvents.push(topic);
          log('in', '流式事件：' + topic);
        };
        client.on('message', onStream);
      }

      const started = performance.now();
      const pending = waitForMessage(
        client,
        (topic, payload, packet) => topic === replyTopic && decode(packet && packet.properties && packet.properties.correlationData) === corrText,
        timeout
      );
      await publish(client, PREFIX + address + REQUESTS, JSON.stringify(body), {
        qos: 1,
        properties: {
          responseTopic: replyTopic,
          correlationData: corr,
          contentType: CONTENT_TYPE,
          userProperties: { 'A2A-Version': A2A_VERSION }
        }
      });
      log('out', '已发布 ' + body.method + ' → ' + PREFIX + address + REQUESTS);

      const reply = await pending;
      const rtt = Math.round(performance.now() - started);
      if (onStream) client.removeListener('message', onStream);

      const rpc = JSON.parse(decode(reply.payload));
      renderCallResult(body, rpc, reply.packet, rtt, streamEvents);
      setBadge('#a2aCallBadge', 'green', '已响应');
      log('ok', '收到响应，耗时 ' + rtt + 'ms');
    } catch (err) {
      setBadge('#a2aCallBadge', 'red', '失败');
      u.$('#a2aResultBadge').className = 'badge red';
      u.$('#a2aResultBadge').textContent = '失败';
      u.$('#a2aResultSub').textContent = err.message;
      u.$('#a2aVerdict').style.background = 'var(--red-soft)';
      u.$('#a2aVerdict').style.borderColor = '#f5c9c9';
      u.$('#a2aVerdictText').textContent = '调用失败';
      u.$('#a2aVerdictSub').textContent = err.message;
      ['#a2aStRtt', '#a2aStState', '#a2aStArtifacts', '#a2aStAssert'].forEach((sel) => {
        const el = u.$(sel);
        if (el) el.textContent = '—';
      });
      u.$('#a2aRawResponse').textContent = '—';
      renderAssertions([{ name: '等待响应', ok: false, detail: err.message }]);
      log('err', '调用失败：' + err.message);
      u.toast('调用失败：' + err.message, 'error');
    } finally {
      btn.disabled = false;
    }
  }

  function renderCallResult(request, rpc, packet, rtt, streamEvents) {
    const props = (packet && packet.properties) || {};
    const task = rpc && rpc.result && rpc.result.status ? rpc.result : null;
    const state = task ? task.status.state : (rpc.error ? 'ERROR' : '—');
    const artifacts = task && Array.isArray(task.artifacts) ? task.artifacts : [];
    const artifactText = artifacts.length && artifacts[0].parts && artifacts[0].parts.length ? artifacts[0].parts[0].text : '';

    const checks = [];
    checks.push({ name: '响应为 JSON-RPC 2.0', ok: String(rpc.jsonrpc) === '2.0', detail: String(rpc.jsonrpc) });
    checks.push({ name: '响应 ID 回显请求 ID', ok: String(rpc.id) === String(request.id), detail: String(rpc.id) });
    checks.push({ name: 'Correlation Data 匹配', ok: true, detail: '按 correlation 匹配到响应' });
    checks.push({
      name: 'Content Type = application/a2a+json',
      ok: props.contentType === CONTENT_TYPE,
      warn: props.contentType === undefined,
      detail: props.contentType === undefined ? 'Broker 转发时丢失该属性（已知缺口）' : String(props.contentType)
    });
    if (rpc.error) {
      checks.push({ name: '返回语义化错误', ok: true, detail: 'code ' + rpc.error.code + '：' + (rpc.error.message || '') });
    } else {
      checks.push({ name: 'Task 状态为终态', ok: ['COMPLETED', 'FAILED', 'CANCELED', 'REJECTED'].indexOf(state) >= 0, detail: state });
      if (state === 'FAILED') {
        const message = task.status.message;
        const messageText = message && message.parts && message.parts.length ? message.parts[0].text : '';
        checks.push({ name: '失败任务携带 status.message', ok: Boolean(messageText), detail: messageText || '缺失' });
      } else {
        checks.push({ name: 'Artifact 非空', ok: artifacts.length > 0, detail: artifacts.length + ' 个' });
      }
    }
    if (streamEvents.length) {
      checks.push({ name: '收到流式事件', ok: true, detail: streamEvents.length + ' 条' });
    }

    const failed = checks.filter((c) => !c.ok && !c.warn).length;
    const warned = checks.filter((c) => c.warn).length;

    u.$('#a2aStRtt').textContent = rtt + ' ms';
    u.$('#a2aStState').textContent = state;
    u.$('#a2aStArtifacts').textContent = String(artifacts.length);
    u.$('#a2aStAssert').textContent = (checks.length - failed) + '/' + checks.length;
    u.$('#a2aRawResponse').textContent = u.safeStringify(rpc);
    u.$('#a2aResultSub').textContent = request.method + ' → ' + val('#a2aCallAddr') + ' · ' + rtt + 'ms';

    const verdict = u.$('#a2aVerdict');
    verdict.style.background = failed ? 'var(--red-soft)' : 'var(--primary-soft)';
    verdict.style.borderColor = failed ? '#f5c9c9' : '#bfe9d7';
    u.$('#a2aVerdictText').textContent = failed ? '断言未全部通过' : (warned ? '链路通过（有告警）' : '链路通过');
    u.$('#a2aVerdictSub').textContent = failed
      ? failed + ' 项断言失败，详见下方断言集'
      : (artifactText ? 'Artifact：' + artifactText : '响应语义符合 A2A 约定');

    const badge = u.$('#a2aResultBadge');
    badge.className = 'badge ' + (failed ? 'red' : warned ? 'amber' : 'green');
    badge.textContent = failed ? '未通过' : '通过';

    renderAssertions(checks);
  }

  /* ------------------------------------------------------------- 工作池 */

  async function runPool() {
    const group = val('#a2aPoolGroup');
    const address = val('#a2aPoolAddr');
    if (!/^[A-Za-z0-9._-]+$/.test(group)) { u.toast('共享组名只能包含字母数字 . _ -', 'error'); return; }
    if (!validAddress(address)) { u.toast('目标地址必须是 org/unit/agent', 'error'); return; }
    const workerCount = Math.min(10, Math.max(1, Number(val('#a2aPoolWorkers')) || 3));
    const taskCount = Math.min(200, Math.max(1, Number(val('#a2aPoolTasks')) || 9));
    const topic = PREFIX + address + REQUESTS;
    const filter = '$share/' + group + '/' + topic;

    const btn = u.$('#btnA2aRunPool');
    btn.disabled = true;
    setBadge('#a2aPoolBadge', 'amber', '运行中');
    u.$('#a2aPoolResult').innerHTML = '<div class="small faint">正在启动 ' + workerCount + ' 个 worker…</div>';

    const workers = [];
    try {
      const caller = await ensureConsole();
      for (let i = 1; i <= workerCount; i += 1) {
        const client = await openClient(connId('lab-a2a-w' + i));
        const worker = { index: i, client: client, count: 0, ids: new Set() };
        client.on('message', (t, p) => {
          if (t !== topic) return;
          worker.count += 1;
          try { worker.ids.add(String(JSON.parse(decode(p)).id)); } catch (e) {}
        });
        await subscribe(client, filter, 1);
        workers.push(worker);
      }
      S.workers = workers;
      log('ok', workerCount + ' 个 worker 已订阅 ' + filter);

      for (let i = 0; i < taskCount; i += 1) {
        const rpcId = 'pool-' + Date.now().toString(36) + '-' + i;
        await publish(caller, topic, JSON.stringify({
          jsonrpc: '2.0',
          id: rpcId,
          method: 'message/send',
          params: { message: { messageId: 'm-' + i, role: 'ROLE_USER', parts: [{ kind: 'text', text: 'pool task ' + i }] } }
        }), { qos: 1 });
      }

      const deadline = Date.now() + 4000;
      while (Date.now() < deadline) {
        const total = workers.reduce((sum, w) => sum + w.count, 0);
        if (total >= taskCount) break;
        await u.sleep(80);
      }

      const counts = workers.map((w) => w.count);
      const total = counts.reduce((a, b) => a + b, 0);
      const unique = new Set(workers.flatMap((w) => Array.from(w.ids))).size;
      const ok = total === taskCount && unique === taskCount;

      u.$('#a2aPoolResult').innerHTML =
        '<div class="kv" style="grid-template-columns:96px 1fr"><span class="k">订阅过滤</span><span class="mono tiny">' + u.escapeHtml(filter) + '</span>' +
        '<span class="k">投递 / 去重</span><span>' + total + ' / ' + unique + '（目标 ' + taskCount + '）</span></div>' +
        '<table class="table" style="margin-top:10px"><thead><tr><th>Worker</th><th>Client ID</th><th>收到</th><th>占比</th></tr></thead><tbody>' +
        workers.map((w) => '<tr><td>#' + w.index + '</td><td class="mono tiny">' + u.escapeHtml(w.client.options.clientId) + '</td><td>' + w.count + '</td><td>' + (total ? Math.round(w.count / total * 100) : 0) + '%</td></tr>').join('') +
        '</tbody></table>' +
        '<div class="verdict" style="margin-top:12px;background:' + (ok ? 'var(--primary-soft)' : 'var(--red-soft)') + ';border-color:' + (ok ? '#bfe9d7' : '#f5c9c9') + '">' +
        '<div class="v-icon" style="background:' + (ok ? 'var(--primary)' : 'var(--red)') + '">' + (ok ? '✓' : '×') + '</div><div><h3>' +
        (ok ? '分发符合预期' : '分发不符合预期') + '</h3><p>' + (ok
          ? '每个任务恰好被一个 worker 消费，无重复投递'
          : (total !== taskCount ? '投递数不等于任务数（' + total + '/' + taskCount + '）' : '存在重复投递')) + '</p></div></div>';

      setBadge('#a2aPoolBadge', ok ? 'green' : 'red', ok ? '通过' : '未通过');
      log(ok ? 'ok' : 'err', '工作池分发：' + total + '/' + taskCount + ' 投递，去重后 ' + unique);
      u.toast(ok ? '分发测试通过' : '分发测试未通过', ok ? undefined : 'error');
    } catch (err) {
      setBadge('#a2aPoolBadge', 'red', '失败');
      u.$('#a2aPoolResult').innerHTML = '<div class="small" style="color:var(--red)">' + u.escapeHtml(err.message) + '</div>';
      log('err', '工作池测试失败：' + err.message);
    } finally {
      workers.forEach((w) => closeClient(w.client));
      S.workers = [];
      btn.disabled = false;
    }
  }

  /* --------------------------------------------------------------- 初始化 */

  function applyProfile() {
    const id = val('#a2aProfile');
    const profile = id ? L.connections.get(id) : null;
    if (!profile) return;
    u.$('#a2aUrl').value = profile.url || '';
    u.$('#a2aUser').value = profile.username || '';
    u.$('#a2aPass').value = profile.password || '';
  }

  function persist() {
    u.storage.set(STORE_KEY, {
      url: val('#a2aUrl'),
      agentAddr: val('#a2aAgentAddr'),
      agentMode: val('#a2aAgentMode'),
      agentDelay: val('#a2aAgentDelay'),
      artifact: val('#a2aAgentArtifact'),
      poolGroup: val('#a2aPoolGroup'),
      poolWorkers: val('#a2aPoolWorkers'),
      poolTasks: val('#a2aPoolTasks')
    });
  }

  function restore() {
    const saved = u.storage.get(STORE_KEY, null);
    if (!saved) return;
    if (saved.agentAddr) u.$('#a2aAgentAddr').value = saved.agentAddr;
    if (saved.agentMode) u.$('#a2aAgentMode').value = saved.agentMode;
    if (saved.agentDelay != null) u.$('#a2aAgentDelay').value = saved.agentDelay;
    if (saved.artifact) u.$('#a2aAgentArtifact').value = saved.artifact;
    if (saved.poolGroup) u.$('#a2aPoolGroup').value = saved.poolGroup;
    if (saved.poolWorkers) u.$('#a2aPoolWorkers').value = saved.poolWorkers;
    if (saved.poolTasks) u.$('#a2aPoolTasks').value = saved.poolTasks;
    if (saved.url) u.$('#a2aUrl').value = saved.url;
    u.$('#a2aCallAddr').value = saved.agentAddr || u.$('#a2aCallAddr').value;
    u.$('#a2aPoolAddr').value = saved.agentAddr || u.$('#a2aPoolAddr').value;
  }

  function init() {
    if (!u.$('#view-a2a')) return;
    restore();
    if (!val('#a2aUrl')) applyProfile();

    const profileSel = u.$('#a2aProfile');
    if (profileSel) profileSel.onchange = () => { applyProfile(); persist(); };
    ['#a2aUrl', '#a2aUser', '#a2aPass'].forEach((sel) => {
      const el = u.$(sel);
      if (el) el.onchange = persist;
    });

    const btnConnect = u.$('#btnA2aConnect');
    if (btnConnect) btnConnect.onclick = async () => {
      btnConnect.disabled = true;
      try {
        if (S.console) { closeClient(S.console); S.console = null; }
        await ensureConsole();
        u.toast('已连接 Broker');
      } catch (err) {
        setBadge('#a2aBrokerBadge', 'red', '连接失败');
        setBadge('#a2aConnState', 'red', '连接失败');
        log('err', '连接失败：' + err.message);
        u.toast('连接失败：' + err.message, 'error');
      } finally {
        btnConnect.disabled = false;
      }
    };

    const btnStart = u.$('#btnA2aStartAgent');
    if (btnStart) btnStart.onclick = startAgent;
    const btnStop = u.$('#btnA2aStopAgent');
    if (btnStop) btnStop.onclick = stopAgent;

    const btnRefresh = u.$('#btnA2aRefreshDiscover');
    if (btnRefresh) btnRefresh.onclick = async () => {
      try {
        const client = await ensureConsole();
        await subscribe(client, DISCOVERY + '#', 1);
        u.toast('已重新订阅发现主题，保留卡片会立即回放');
        log('info', '重新订阅 ' + DISCOVERY + '#');
      } catch (err) {
        u.toast('刷新失败：' + err.message, 'error');
      }
    };

    const methodSel = u.$('#a2aCallMethod');
    if (methodSel) methodSel.onchange = () => { resetBody(); };
    const btnReset = u.$('#btnA2aResetBody');
    if (btnReset) btnReset.onclick = resetBody;
    const btnSend = u.$('#btnA2aSend');
    if (btnSend) btnSend.onclick = sendCall;
    const btnPool = u.$('#btnA2aRunPool');
    if (btnPool) btnPool.onclick = runPool;

    const btnClear = u.$('#btnA2aClearLog');
    if (btnClear) btnClear.onclick = () => { S.logLines = []; renderLog(); };

    u.$$('#a2aAgentAddr, #a2aAgentMode, #a2aAgentDelay, #a2aAgentArtifact, #a2aPoolGroup, #a2aPoolWorkers, #a2aPoolTasks')
      .forEach((el) => { el.onchange = persist; });

    if (!u.$('#a2aCallBody').value) resetBody();
    renderDiscovery();
    renderLog();
    setBadge('#a2aBrokerBadge', 'gray', '未连接');
  }

  L.a2a = { init: init };
})();
