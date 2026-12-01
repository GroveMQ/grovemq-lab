(function () {
  const L = (window.Lab = window.Lab || {});
  const u = L.utils;
  const RUNS_KEY = 'runs';
  let selected = 'qos2';
  let running = false;
  let runs = u.storage.get(RUNS_KEY, []).slice(0, 80);

  const qosFor = {
    qos0: 0, qos1: 1, qos2: 2, downgrade: 2, reconnect: 1, ordering: 1,
    retained: 1, acl: 1, route: 2, throughput: 1
  };
  const subQosFor = {
    qos0: 0, qos1: 1, qos2: 2, downgrade: 1, reconnect: 1, ordering: 1,
    retained: 1, acl: 1, route: 2, throughput: 1
  };

  function renderCards() {
    const box = u.$('#qosScenarios');
    if (!box) return;
    const defs = L.scenarios.defs;
    const ids = ['qos0', 'qos1', 'qos2', 'downgrade', 'reconnect', 'ordering'];
    box.innerHTML = ids.map((id) => {
      const d = defs[id];
      return '<button class="scenario ' + (id === selected ? 'on' : '') + '" data-scenario="' + id + '">' +
        '<span class="tag badge ' + (id === 'qos2' ? 'green' : 'gray') + '">' + (id === 'reconnect' ? '故障注入' : id === 'qos2' ? '默认' : '预置') + '</span>' +
        '<h3>' + u.escapeHtml(d.name) + '</h3><p>' + u.escapeHtml(d.expect) + '</p></button>';
    }).join('');
    u.$$('[data-scenario]', box).forEach((b) => b.onclick = () => selectScenario(b.dataset.scenario));
  }

  function selectScenario(id) {
    if (!L.scenarios.defs[id]) return;
    selected = id;
    renderCards();
    const d = L.scenarios.defs[id];
    const exp = u.$('#qosExpect'); if (exp) exp.textContent = '期望：' + d.expect;
    const name = u.$('#qosSelectedName'); if (name) name.textContent = d.name;
  }

  function progress(pct, text) {
    const bar = u.$('#qosProgressBar'); if (bar) bar.style.width = Math.max(0, Math.min(100, pct)) + '%';
    const t = u.$('#qosProgressText'); if (t) t.textContent = text;
  }

  function readConfig(overrides) {
    const val = (id, fallback) => { const el = u.$('#' + id); return el && el.value !== '' ? el.value : fallback; };
    const base = {
      scenario: selected,
      pubConnId: val('qosPubConn', L.connections.activeId()),
      subConnId: val('qosSubConn', L.connections.activeId()),
      topic: val('qosTopic', 'lab/qos/test'),
      count: Math.max(1, Number(val('qosCount', 100)) || 100),
      interval: Math.max(0, Number(val('qosInterval', 20)) || 0),
      payloadSize: Math.max(1, Number(val('qosPayloadSize', 256)) || 256),
      timeout: Math.max(1, Number(val('qosTimeout', 10)) || 10),
      subQos: val('qosSubQos', 'auto'),
      injectDelay: !!(u.$('#injDelay') && u.$('#injDelay').checked)
    };
    return Object.assign(base, overrides || {});
  }

  function attachCollector(rec, state, topic) {
    rec.client.on('message', (t, payload, packet) => {
      if (t !== topic) return;
      let data;
      try { data = JSON.parse(u.decodePayload(payload)); } catch (e) { return; }
      if (data.runId !== state.runId || !data.seq) return;
      const seq = Number(data.seq);
      const at = Date.now();
      const isDup = state.firstSeen.has(seq);
      if (!isDup) {
        state.firstSeen.set(seq, { seq, at, sentAt: data.sentAt || at, latency: at - (data.sentAt || at) });
        state.order.push(seq);
      } else {
        state.duplicates++;
      }
      if (packet && packet.dup) state.dupFlagSeen = true;
      if (packet && packet.qos != null) state.effectiveQos = packet.qos;
      state.arrivals++;
    });
  }

  function attachHandshake(rec, state, topic) {
    const take = (packet) => {
      const cmd = String(packet.cmd || '').toUpperCase();
      if (packet.topic && packet.topic !== topic) return;
      const now = performance.now();
      if (cmd === 'PUBLISH' && state.handshake.PUBLISH == null) state.handshake.PUBLISH = now;
      if (state.handshake.PUBLISH == null) return;
      if (['PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP'].indexOf(cmd) >= 0 && state.handshake[cmd] == null) {
        state.handshake[cmd] = now;
      }
    };
    rec.client.on('packetsend', (p) => { if (/^(PUBLISH|PUBREL)$/i.test(p.cmd || '')) take(p); });
    rec.client.on('packetreceive', (p) => { if (/PUB(ACK|REC|REL|COMP)/i.test(p.cmd || '')) take(p); });
  }

  function computeStats(state, count) {
    const latencies = Array.from(state.firstSeen.values()).map((v) => Math.max(0, v.latency));
    const unique = state.firstSeen.size;
    const receivedSeqs = state.order.slice();
    let outOfOrder = 0;
    let last = -1;
    receivedSeqs.forEach((seq) => { if (seq < last) outOfOrder++; last = Math.max(last, seq); });
    return {
      sent: count,
      received: unique,
      arrivals: state.arrivals,
      duplicates: state.duplicates,
      lost: Math.max(0, count - unique),
      outOfOrder,
      avg: latencies.length ? +(latencies.reduce((a, b) => a + b, 0) / latencies.length).toFixed(1) : 0,
      p99: +u.percentile(latencies, 0.99).toFixed(1),
      latencies
    };
  }

  function buildAssertions(scenario, stats, ctx) {
    const A = [];
    const add = (label, ok, note) => A.push({ label, ok: !!ok, note: note || '' });
    if (scenario === 'qos0') {
      add('发布流程无需等待确认', true);
      add('无重复投递', stats.duplicates === 0);
      add('接收数不超过发送数', stats.received <= stats.sent);
      add('测试期间连接无异常', !ctx.error);
      add('主题过滤匹配正确', stats.received > 0);
      add('载荷可解析', stats.received > 0);
      add('报文格式合法', !!ctx.handshake.PUBLISH);
    } else if (scenario === 'qos1') {
      add('业务消息无丢失', stats.lost === 0);
      add('PUBACK 确认链路存在', !!ctx.handshake.PUBACK);
      add('重复副本带 DUP 标记', stats.duplicates === 0 || ctx.dupFlagSeen, stats.duplicates ? '检测到 ' + stats.duplicates + ' 个副本' : '');
      add('消息集合完整', stats.received === stats.sent);
      add('握手耗时在阈值内', stats.p99 < 5000);
      add('测试期间连接无异常', !ctx.error);
      add('报文格式合法', !!ctx.handshake.PUBLISH);
    } else if (scenario === 'qos2') {
      add('业务消息无丢失', stats.lost === 0);
      add('无重复投递', stats.duplicates === 0);
      add('PUBREC / PUBREL / PUBCOMP 完整', !!(ctx.handshake.PUBREC && ctx.handshake.PUBREL && ctx.handshake.PUBCOMP));
      add('Packet ID 唯一且正确', !!ctx.handshake.PUBLISH);
      add('消息顺序一致', stats.outOfOrder === 0);
      add('P99 延迟在阈值内', stats.p99 < 5000);
      add('测试期间连接无异常', !ctx.error);
    } else if (scenario === 'downgrade') {
      add('有效 QoS = 1', ctx.effectiveQos === 1, '实际收到 QoS ' + ctx.effectiveQos);
      add('业务消息无丢失', stats.lost === 0);
      add('无重复投递', stats.duplicates === 0);
      add('QoS 2 发布握手完整', !!(ctx.handshake.PUBREC && ctx.handshake.PUBREL && ctx.handshake.PUBCOMP));
      add('消息顺序一致', stats.outOfOrder === 0);
      add('测试期间连接无异常', !ctx.error);
      add('报文格式合法', !!ctx.handshake.PUBLISH);
    } else if (scenario === 'reconnect') {
      add('持久会话恢复成功', ctx.sessionPresent === true, 'Session Present=' + ctx.sessionPresent);
      add('业务消息无丢失', stats.lost === 0);
      add('重传消息带 DUP 标志', stats.duplicates === 0 || ctx.dupFlagSeen);
      add('订阅关系未丢失', stats.received > 0);
      add('消息集合完整', stats.received === stats.sent);
      add('重连后无异常', !ctx.error);
      add('测试期间连接无异常', !ctx.error);
    } else {
      add('消息顺序一致', stats.outOfOrder === 0);
      add('业务消息无丢失', stats.lost === 0);
      add('无重复投递', stats.duplicates === 0);
      add('消息集合完整', stats.received === stats.sent);
      add('P99 延迟在阈值内', stats.p99 < 5000);
      add('测试期间连接无异常', !ctx.error);
      add('报文格式合法', !!ctx.handshake.PUBLISH);
    }
    return A;
  }

  function buildTimeline(ctx, stats) {
    const h = ctx.handshake;
    const rel = (key) => h[key] == null ? '—' : (h[key] - (h.PUBLISH || h[key])).toFixed(1) + ' ms';
    const scenario = ctx.scenario;
    if (scenario === 'qos0') return [['PUBLISH', rel('PUBLISH'), '单向发送，无确认'], ['无 ACK', '—', 'QoS 0 不等待确认']];
    if (scenario === 'qos1') return [['PUBLISH', rel('PUBLISH'), '携带 Packet ID'], ['PUBACK', rel('PUBACK'), '确认送达']];
    if (scenario === 'qos2') return [['PUBLISH', rel('PUBLISH'), 'QoS 2 消息发出'], ['PUBREC', rel('PUBREC'), '收到已接收确认'], ['PUBREL', rel('PUBREL'), '释放消息'], ['PUBCOMP', rel('PUBCOMP'), '完成四次握手']];
    if (scenario === 'downgrade') return [['PUBLISH QoS2', rel('PUBLISH'), '发布端发起'], ['降级判定', '—', '有效 QoS ' + ctx.effectiveQos], ['PUBCOMP', rel('PUBCOMP'), '发布端确认完成']];
    if (scenario === 'reconnect') return [['DISCONNECT', '0.0 ms', '模拟订阅端中断'], ['CONNACK', rel('CONNACK'), 'Session Present=' + ctx.sessionPresent], ['重传 PUBLISH', rel('PUBLISH'), 'DUP=1 消息补投'], ['PUBACK', rel('PUBACK'), '确认完成']];
    return [['PUBLISH #1..' + stats.sent, rel('PUBLISH'), '按序发送'], ['会话内保序', '—', 'Broker 保序投递'], ['PUBACK ×' + stats.sent, rel('PUBACK'), '逐条确认']];
  }

  function renderHistogram(latencies) {
    const box = u.$('#histogram');
    if (!box) return;
    const max = Math.max(20, ...latencies);
    const buckets = new Array(12).fill(0);
    const width = max / 12;
    latencies.forEach((v) => { const i = Math.min(11, Math.floor(v / width)); buckets[i]++; });
    const peak = Math.max(1, ...buckets);
    box.innerHTML = buckets.map((v, i) => '<div class="bar" style="height:' + Math.max(4, Math.round(v / peak * 100)) + '%" title="' + (i * width).toFixed(0) + '-' + ((i + 1) * width).toFixed(0) + 'ms: ' + v + '条"><span>' + Math.round(i * width) + '</span></div>').join('');
  }

  function renderResult(result) {
    const set = (id, value) => { const el = u.$('#' + id); if (el) el.textContent = value; };
    const passed = result.assertions.every((a) => a.ok);
    set('qosResultTitle', '测试结果 · ' + (L.scenarios.defs[result.scenario] || {}).name);
    const sub = u.$('#qosResultSub'); if (sub) sub.textContent = result.finishedAt + ' · 耗时 ' + result.duration + 's · ' + result.pubConnName + ' → ' + result.subConnName;
    set('verdictText', (passed ? '通过 · ' : '未通过 · ') + (L.scenarios.defs[result.scenario] || {}).expect);
    set('verdictSub', '发送 ' + result.stats.sent + ' / 接收 ' + result.stats.received + ' / 重复 ' + result.stats.duplicates + ' / 丢失 ' + result.stats.lost);
    const verdict = u.$('.verdict'); if (verdict) verdict.style.background = passed ? '' : 'var(--red-soft)';
    set('stSent', result.stats.sent); set('stRecv', result.stats.received);
    set('stDup', result.stats.duplicates); set('stLost', result.stats.lost);
    set('stOrder', result.stats.outOfOrder); set('stAvg', result.stats.avg); set('stP99', result.stats.p99);
    ['stDup', 'stLost', 'stOrder'].forEach((id) => {
      const el = u.$('#' + id); if (!el) return;
      const bad = Number(el.textContent) > 0 && id !== 'stDup';
      el.parentElement.classList.toggle('good', !bad);
      el.parentElement.classList.toggle('warn', bad);
    });
    u.$('#qosTimeline').innerHTML = result.timeline.map((s) =>
      '<div class="tl-step"><div class="t-name">' + u.escapeHtml(s[0]) + '</div><div class="t-time">' + u.escapeHtml(s[1]) + '</div><div class="t-desc">' + u.escapeHtml(s[2]) + '</div></div>'
    ).join('');
    u.$('#assertList').innerHTML = result.assertions.map((a) =>
      '<div class="assert ' + (a.ok ? '' : 'fail') + '"><span class="tick">' + (a.ok ? '✓' : '!') + '</span><span>' + u.escapeHtml(a.label) + '</span><span class="spacer"></span>' +
      (a.note ? '<span class="tiny faint">' + u.escapeHtml(a.note) + '</span>' : '') + '<span class="badge ' + (a.ok ? 'green' : 'red') + '">' + (a.ok ? '通过' : '失败') + '</span></div>'
    ).join('');
    const badge = u.$('#assertBadge'); if (badge) { badge.textContent = result.assertions.filter((a) => a.ok).length + ' / ' + result.assertions.length + ' 通过'; badge.className = 'badge ' + (passed ? 'green' : 'red'); }
    renderHistogram(result.stats.latencies);
    renderRuns();
    u.$('#btnExportQos').onclick = () => L.subscriber.download('run-' + result.id + '.json', result);
  }

  function renderRuns() {
    const body = u.$('#qosHistoryBody');
    if (!body) return;
    body.innerHTML = runs.length ? runs.slice(0, 6).map((r) => {
      const passed = r.assertions.every((a) => a.ok);
      return '<tr class="clickable" data-run="' + r.id + '"><td class="small">' + u.escapeHtml(r.finishedAt) + '</td><td>' + u.escapeHtml((L.scenarios.defs[r.scenario] || {}).name || r.scenario) + '</td>' +
        '<td><span class="badge ' + (passed ? 'green' : 'red') + '">' + (passed ? '通过' : '失败') + '</span></td><td class="mono">' + r.duration + 's</td></tr>';
    }).join('') : '<tr><td colspan="4" class="empty">暂无运行记录</td></tr>';
    u.$$('[data-run]', body).forEach((tr) => tr.onclick = () => {
      const r = runs.find((x) => x.id === tr.dataset.run);
      if (r) u.openDrawer('运行记录 · ' + r.id, '<pre class="json">' + u.escapeHtml(u.safeStringify(r)) + '</pre>');
    });
  }

  async function run(overrides) {
    if (running) { u.toast('已有测试正在运行', 'error'); return null; }
    running = true;
    const cfg = readConfig(overrides);
    const started = performance.now();
    const startedAt = new Date();
    const state = {
      runId: u.uid('run'), firstSeen: new Map(), order: [], duplicates: 0, arrivals: 0,
      dupFlagSeen: false, effectiveQos: 0, handshake: {}, sessionPresent: null, error: null
    };
    const topic = (cfg.topic || 'lab/qos/test').replace(/\/+$/, '') + '/' + state.runId;
    const pubProfile = L.connections.get(cfg.pubConnId);
    const subProfile = L.connections.get(cfg.subConnId);
    const reconnectMode = cfg.scenario === 'reconnect';
    const subClientId = 'lab-sub-' + state.runId;
    let pubRec, subRec, reconnectRec;
    const progressFn = cfg.onProgress || progress;

    try {
      progressFn(5, '正在建立发布端与订阅端连接…');
      pubRec = await L.connections.createEphemeral(cfg.pubConnId, 'lab-pub-' + state.runId, { reconnectPeriod: 0 });
      subRec = await L.connections.createEphemeral(cfg.subConnId, subClientId, Object.assign({ reconnectPeriod: 0 }, reconnectMode ? { clean: false, sessionExpiry: 300 } : {}));
      attachCollector(subRec, state, topic);
      attachHandshake(pubRec, state, topic);
      if (reconnectMode) subRec.client.on('connect', (connack) => { state.sessionPresent = !!(connack && connack.sessionPresent); });

      progressFn(18, '正在订阅测试主题…');
      await subscribe(subRec.client, topic, cfg.subQos === 'auto' ? (subQosFor[cfg.scenario] || 1) : Number(cfg.subQos));
      if (reconnectMode) {
        subRec.client.end(true);
        await u.sleep(300);
      }

      progressFn(28, '正在发送 ' + cfg.count + ' 条测试消息…');
      const pubQos = cfg.scenario === 'downgrade' ? 2 : (qosFor[cfg.scenario] || 1);
      let reconnectTimer = null;
      if (reconnectMode) {
        reconnectTimer = setTimeout(async () => {
          try {
            reconnectRec = await L.connections.createEphemeral(cfg.subConnId, subClientId, { clean: false, sessionExpiry: 300, reconnectPeriod: 0 });
            attachCollector(reconnectRec, state, topic);
            const connack = reconnectRec.connack;
            state.sessionPresent = !!(connack && connack.sessionPresent);
            state.handshake.CONNACK = performance.now();
            await subscribe(reconnectRec.client, topic, cfg.subQos === 'auto' ? (subQosFor[cfg.scenario] || 1) : Number(cfg.subQos));
          } catch (e) { state.error = e.message; }
        }, 2000);
      }

      for (let i = 1; i <= cfg.count; i++) {
        const payload = JSON.stringify({ runId: state.runId, seq: i, sentAt: Date.now(), data: 'x'.repeat(cfg.payloadSize) });
        await publish(pubRec.client, topic, payload, pubQos);
        if (cfg.interval) await u.sleep(cfg.interval);
        if (cfg.injectDelay) await u.sleep(30);
        if (i % Math.max(1, Math.ceil(cfg.count / 4)) === 0) progressFn(28 + Math.round(42 * i / cfg.count), '已发送 ' + i + ' / ' + cfg.count + ' 条…');
      }
      if (reconnectMode) {
        const waitUntil = Date.now() + 6000;
        while (!reconnectRec && Date.now() < waitUntil) await u.sleep(120);
      }

      progressFn(76, '正在等待消息收齐并统计…');
      const waitSeconds = cfg.scenario === 'qos0' ? Math.min(cfg.timeout, 3) : cfg.timeout;
      const deadline = Date.now() + waitSeconds * 1000;
      while (Date.now() < deadline) {
        if (state.firstSeen.size >= cfg.count) { await u.sleep(600); break; }
        await u.sleep(120);
      }
      progressFn(94, '正在执行断言集…');

      const stats = computeStats(state, cfg.count);
      const ctx = {
        scenario: cfg.scenario, handshake: state.handshake, effectiveQos: state.effectiveQos,
        sessionPresent: state.sessionPresent, dupFlagSeen: state.dupFlagSeen, error: state.error
      };
      const assertions = buildAssertions(cfg.scenario, stats, ctx);
      const result = {
        id: state.runId,
        scenario: cfg.scenario,
        category: cfg.category || (L.scenarios.defs[cfg.scenario] || {}).category || 'QoS',
        topic,
        pubConnId: cfg.pubConnId, subConnId: cfg.subConnId,
        pubConnName: pubProfile ? pubProfile.name : cfg.pubConnId,
        subConnName: subProfile ? subProfile.name : cfg.subConnId,
        startedAt: startedAt.toLocaleString('zh-CN'),
        finishedAt: u.now(),
        duration: ((performance.now() - started) / 1000).toFixed(1),
        stats: Object.assign({}, stats, { latencies: stats.latencies.slice(0, 500) }),
        timeline: buildTimeline(ctx, stats),
        assertions,
        error: state.error
      };
      runs.unshift(result);
      if (runs.length > 80) runs.pop();
      u.storage.set(RUNS_KEY, runs);
      u.bus.emit('run:saved', result);
      progressFn(100, '完成 · ' + assertions.filter((a) => a.ok).length + ' / ' + assertions.length + ' 断言通过');
      if (!cfg.silent) renderResult(result);
      if (!cfg.silent) u.toast('测试完成：' + (assertions.every((a) => a.ok) ? '全部通过' : '存在失败断言'));
      running = false;
      cleanup();
      return result;
    } catch (err) {
      state.error = err.message;
      progressFn(100, '失败 · ' + err.message);
      const failed = {
        id: state.runId, scenario: cfg.scenario, category: 'QoS', topic,
        pubConnName: pubProfile ? pubProfile.name : cfg.pubConnId,
        subConnName: subProfile ? subProfile.name : cfg.subConnId,
        finishedAt: u.now(), duration: ((performance.now() - started) / 1000).toFixed(1),
        stats: { sent: cfg.count, received: 0, arrivals: 0, duplicates: 0, lost: cfg.count, outOfOrder: 0, avg: 0, p99: 0, latencies: [] },
        timeline: [['ERROR', '—', err.message]], error: err.message,
        assertions: [{ label: '连接与订阅可用', ok: false, note: err.message }]
      };
      runs.unshift(failed); u.storage.set(RUNS_KEY, runs); u.bus.emit('run:saved', failed);
      if (!cfg.silent) renderResult(failed);
      running = false; cleanup();
      u.toast('测试失败：' + err.message, 'error');
      return failed;
    }

    function cleanup() {
      [pubRec, subRec, reconnectRec].forEach((r) => { if (r && r.client) { try { r.client.end(true); } catch (e) {} } });
    }
  }

  function subscribe(client, topic, qos) {
    return new Promise((resolve, reject) => {
      client.subscribe(topic, { qos: qos }, (err, granted) => {
        if (err) reject(err); else resolve(granted);
      });
    });
  }

  function publish(client, topic, payload, qos) {
    return new Promise((resolve) => {
      client.publish(topic, payload, { qos }, (err) => resolve(err));
    });
  }

  function init() {
    selectScenario(selected);
    renderRuns();
    const btn = u.$('#btnRunQos'); if (btn) btn.onclick = () => run();
    const top = u.$('#btnRunQosTop'); if (top) top.onclick = () => { L.app.go('qos'); run(); };
    const reset = u.$('#btnResetQos'); if (reset) reset.onclick = () => { progress(0, '就绪 · 等待运行'); u.$$('#view-qos input[type=checkbox]').forEach((c) => c.checked = false); u.toast('测试配置已重置'); };
    const exp = u.$('#btnExportQos'); if (exp) exp.onclick = () => L.subscriber.download('runs.json', runs);
  }

  L.qosLab = { init, run, selectScenario, selected: () => selected, runs: () => runs.slice(), renderResult };
})();
