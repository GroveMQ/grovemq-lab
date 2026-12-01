(function () {
  const L = (window.Lab = window.Lab || {});
  const u = L.utils;
  const SUBS_KEY = 'subscriptions';
  let subscriptions = u.storage.get(SUBS_KEY, []);
  if (!Array.isArray(subscriptions)) subscriptions = [];
  let messages = [];
  let paused = false;
  let restoring = false;

  function addLocal(entry) {
    messages.unshift(Object.assign({
      id: u.uid('local'), at: Date.now(), time: u.now(), direction: 'out',
      conn: entry.conn || '当前连接', retain: false, dup: false, qos: 0, properties: null
    }, entry));
    if (messages.length > 300) messages.pop();
    renderStream();
  }

  function renderSubs() {
    const box = u.$('#subList');
    if (!box) return;
    box.innerHTML = subscriptions.length ? subscriptions.map((s, i) =>
      '<span class="sub-chip"><code>' + u.escapeHtml(s.topic) + '</code>' +
      '<span class="badge q' + s.qos + '">QoS ' + s.qos + '</span>' +
      (s.group ? '<span class="badge violet">' + u.escapeHtml(s.group) + '</span>' : '') +
      '<span class="tiny faint">' + u.escapeHtml(s.options || '') + '</span>' +
      '<button class="btn sm ghost" data-unsub="' + i + '" style="padding:0 4px">×</button></span>'
    ).join('') : '<span class="small faint">暂无订阅</span>';
    u.$$('[data-unsub]', box).forEach((b) => b.onclick = () => removeSubscription(Number(b.dataset.unsub)));
  }

  function persistSubs() {
    u.storage.set(SUBS_KEY, subscriptions.map((s) => ({
      topic: s.topic, qos: s.qos, group: s.group || '', connId: s.connId,
      nl: !!s.nl, rap: !!s.rap, rh: Number(s.rh) || 0
    })));
  }

  function doSubscribe(client, sub, done) {
    const opts = { qos: Number(sub.qos) || 0 };
    if (client.options && client.options.protocolVersion === 5) {
      opts.nl = !!sub.nl; opts.rap = !!sub.rap; opts.rh = Number(sub.rh) || 0;
    }
    client.subscribe(sub.topic, opts, (err, granted) => {
      if (err) { done && done(err); return; }
      const grantedQos = granted && granted[0] ? granted[0].qos : opts.qos;
      done && done(null, grantedQos);
    });
  }

  async function addSubscription() {
    const sel = u.$('#subConnSelect') || u.$('[data-conn-select]');
    const connId = sel ? sel.value : L.connections.activeId();
    let topic = ((u.$('#subTopic') || {}).value || '').trim();
    if (!topic) { u.toast('请填写 Topic Filter', 'error'); return; }
    const group = ((u.$('#shareGroup') || {}).value || '').trim();
    if (group && !topic.startsWith('$share/')) topic = '$share/' + group.replace(/^\$share\//, '') + '/' + topic;
    const qos = Number((u.$('#subQos') || {}).value || 0);
    const nl = !!(u.$('#subNL') && u.$('#subNL').checked);
    const rap = !!(u.$('#subRAP') && u.$('#subRAP').checked);
    const rh = Number((u.$('#subRH') || {}).value || 0);
    let rec;
    try { rec = await L.connections.ensureConnected(connId); } catch (e) { return; }
    const opts = { qos: qos };
    if (rec.client.options.protocolVersion === 5) { opts.nl = nl; opts.rap = rap; opts.rh = rh; }
    rec.client.subscribe(topic, opts, (err, granted) => {
      if (err) { u.toast('订阅失败：' + err.message, 'error'); return; }
      const grantedQos = granted && granted[0] ? granted[0].qos : qos;
      subscriptions.push({ topic, qos: grantedQos, group, connId, nl, rap, rh, options: 'NL=' + (nl ? 1 : 0) + ' RAP=' + (rap ? 1 : 0) + ' RH=' + rh });
      persistSubs();
      renderSubs();
      u.toast('订阅成功：' + topic + ' · 有效 QoS ' + grantedQos);
    });
  }

  function removeSubscription(index) {
    const sub = subscriptions[index];
    if (!sub) return;
    if (L.connections.isOnline(sub.connId)) {
      const client = L.connections.getClient(sub.connId);
      if (client) client.unsubscribe(sub.topic);
    }
    subscriptions.splice(index, 1);
    persistSubs();
    renderSubs();
    u.toast('已取消订阅：' + sub.topic);
  }

  function removeByConn(connId) {
    const before = subscriptions.length;
    subscriptions = subscriptions.filter((s) => s.connId !== connId);
    if (subscriptions.length !== before) { persistSubs(); renderSubs(); }
  }

  function restoreFor(connId) {
    const client = L.connections.getClient(connId);
    const subs = subscriptions.filter((s) => s.connId === connId);
    if (!client || !subs.length) return Promise.resolve({ restored: 0, failed: 0 });
    let restored = 0;
    let failed = 0;
    return Promise.all(subs.map((s) => new Promise((resolve) => {
      doSubscribe(client, s, (err, grantedQos) => {
        if (err) {
          failed += 1;
        } else {
          s.qos = grantedQos;
          s.options = 'NL=' + (s.nl ? 1 : 0) + ' RAP=' + (s.rap ? 1 : 0) + ' RH=' + (Number(s.rh) || 0);
          restored += 1;
        }
        resolve();
      });
    }))).then(() => {
      if (restored) { persistSubs(); renderSubs(); }
      return { restored, failed };
    });
  }

  async function restore() {
    // Drop subscriptions whose connection profile was deleted.
    const before = subscriptions.length;
    subscriptions = subscriptions.filter((s) => s && s.topic && L.connections.get(s.connId));
    if (subscriptions.length !== before) persistSubs();
    renderSubs();

    const storedLive = u.storage.get('liveConnections', []);
    const live = (Array.isArray(storedLive) ? storedLive : []).filter((id) => L.connections.get(id));
    if (!live.length) return;

    restoring = true;
    let restored = 0;
    let failed = 0;
    try {
      for (const connId of live) {
        try { await L.connections.ensureConnected(connId); } catch (e) { continue; }
        const r = await restoreFor(connId);
        restored += r.restored;
        failed += r.failed;
      }
    } finally {
      restoring = false;
    }
    if (restored) u.toast('已自动重连并恢复 ' + restored + ' 个订阅' + (failed ? '（' + failed + ' 个失败）' : ''));
  }

  function renderStream() {
    const body = u.$('#streamBody');
    if (!body) return;
    const q = ((u.$('#streamSearch') || {}).value || '').trim().toLowerCase();
    const fq = (u.$('#streamQos') || {}).value || '';
    const list = messages.filter((m) => (!fq || String(m.qos) === fq) && (!q || (m.topic || '').toLowerCase().includes(q) || (m.text || '').toLowerCase().includes(q)));
    body.innerHTML = list.length ? list.slice(0, 120).map((m) =>
      '<tr class="clickable" data-msg="' + m.id + '">' +
      '<td class="mono tiny">' + u.escapeHtml(m.time) + '</td>' +
      '<td><span class="badge ' + (m.direction === 'in' ? 'blue' : 'gray') + '">' + (m.direction === 'in' ? '↓ 接收' : '↑ 发布') + '</span></td>' +
      '<td class="mono ellipsis">' + u.escapeHtml(m.topic) + '</td>' +
      '<td><span class="badge q' + m.qos + '">QoS ' + m.qos + '</span></td>' +
      '<td class="small">' + (m.retain ? '<span class="badge amber">Retain</span>' : '<span class="faint">—</span>') + '</td>' +
      '<td class="mono ellipsis faint">' + u.escapeHtml((m.text || '').slice(0, 90)) + '</td>' +
      '<td class="mono small">' + u.formatBytes(m.size) + '</td>' +
      '<td class="tiny faint">' + u.escapeHtml(m.conn) + '</td></tr>'
    ).join('') : '<tr><td colspan="8" class="empty">暂无消息。请先建立订阅，再发布消息。</td></tr>';
    u.$$('[data-msg]', body).forEach((tr) => tr.onclick = () => showDetail(tr.dataset.msg));
    renderMini();
  }

  function renderMini() {
    const box = u.$('#miniStream');
    if (!box) return;
    box.innerHTML = messages.slice(0, 4).map((m) =>
      '<div class="row" style="padding:7px 4px;border-bottom:1px solid #f0f2f6">' +
      '<span class="badge q' + m.qos + '">Q' + m.qos + '</span>' +
      '<span class="mono tiny ellipsis" style="flex:1">' + u.escapeHtml(m.topic) + '</span>' +
      '<span class="tiny faint">' + u.escapeHtml(m.time) + '</span></div>'
    ).join('') || '<div class="empty">暂无消息</div>';
  }

  function showDetail(id) {
    const m = messages.find((x) => x.id === id);
    if (!m) return;
    const props = m.properties ? u.safeStringify(m.properties) : '无';
    u.openDrawer('消息详情 · ' + m.id,
      '<div class="kv"><span class="k">时间</span><span class="mono">' + u.escapeHtml(m.time) + '</span>' +
      '<span class="k">方向</span><span>' + (m.direction === 'in' ? '订阅端接收' : '发布端发送') + '</span>' +
      '<span class="k">连接</span><span>' + u.escapeHtml(m.conn) + '</span>' +
      '<span class="k">Topic</span><span class="mono">' + u.escapeHtml(m.topic) + '</span>' +
      '<span class="k">QoS</span><span><span class="badge q' + m.qos + '">QoS ' + m.qos + '</span></span>' +
      '<span class="k">Retain</span><span>' + (m.retain ? '是' : '否') + '</span>' +
      '<span class="k">DUP</span><span>' + (m.dup ? '是' : '否') + '</span>' +
      '<span class="k">Packet ID</span><span class="mono">' + (m.packetId || '—') + '</span>' +
      '<span class="k">大小</span><span class="mono">' + u.formatBytes(m.size) + '</span></div>' +
      '<h4>Payload（UTF-8）</h4><div class="hex">' + u.escapeHtml(m.text || '') + '</div>' +
      '<h4>Hex 原文</h4><div class="hex">' + u.hex(m.payload != null ? m.payload : m.text, 256) + '</div>' +
      '<h4>MQTT 5.0 属性</h4><pre class="json">' + u.escapeHtml(props) + '</pre>');
  }

  function init() {
    renderSubs(); renderStream();
    u.bus.on('message', (m) => {
      if (m.hidden || paused) return;
      messages.unshift(Object.assign({}, m, {
        id: u.uid('msg'), time: new Date(m.at).toTimeString().slice(0, 8) + '.' + String(new Date(m.at).getMilliseconds()).padStart(3, '0'),
        direction: 'in', text: m.text, size: m.payload && m.payload.length != null ? m.payload.length : (m.text || '').length
      }));
      if (messages.length > 300) messages.pop();
      renderStream();
    });
    u.bus.on('conn:ready', ({ id }) => { if (!restoring) restoreFor(id); });
    const btn = u.$('#btnAddSub'); if (btn) btn.onclick = addSubscription;
    const search = u.$('#streamSearch'); if (search) search.oninput = renderStream;
    const qosSel = u.$('#streamQos'); if (qosSel) qosSel.onchange = renderStream;
    const pause = u.$('#btnPauseStream'); if (pause) pause.onclick = () => { paused = !paused; pause.textContent = paused ? '继续' : '暂停'; u.toast(paused ? '消息流已暂停' : '消息流已恢复'); };
    const clear = u.$('#btnClearStream'); if (clear) clear.onclick = () => { messages = []; renderStream(); };
    const exp = u.$('#btnExportStream'); if (exp) exp.onclick = () => download('messages.json', messages.map((m) => ({ time: m.time, topic: m.topic, qos: m.qos, retain: m.retain, payload: m.text })));
    restore();
  }

  function download(name, data) {
    const blob = new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' });
    const a = document.createElement('a');
    a.href = URL.createObjectURL(blob); a.download = name; a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 1000);
    u.toast('已导出 ' + name);
  }

  L.subscriber = { init, addLocal, renderStream, download, removeByConn };
})();
