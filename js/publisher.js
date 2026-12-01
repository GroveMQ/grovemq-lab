(function () {
  const L = (window.Lab = window.Lab || {});
  const u = L.utils;
  let qos = 1;
  let payloadMode = 'text';
  let burstTimer = null;
  const history = u.storage.get('publish-history', []).slice(0, 60);

  const payloadSamples = {
    text: 'hello from grovemq-lab',
    json: '{\n  "deviceId": "device001",\n  "temperature": 26.4,\n  "humidity": 61\n}',
    hex: '48 65 6C 6C 6F 00 01'
  };

  function buildPayload() {
    const raw = (u.$('#pubPayload') || {}).value || '';
    if (payloadMode === 'hex') {
      const bytes = raw.replace(/[^0-9a-fA-F]/g, '').match(/.{2}/g) || [];
      return new Uint8Array(bytes.map((b) => parseInt(b, 16)));
    }
    if (payloadMode === 'json') {
      try { JSON.parse(raw); } catch (e) { u.toast('Payload 不是合法 JSON，仍将按文本发送', 'error'); }
    }
    return raw;
  }

  function publishOptions(protocolVersion) {
    const opts = {
      qos: qos,
      retain: !!(u.$('#pubRetain') && u.$('#pubRetain').checked)
    };
    if (Number(protocolVersion) !== 5) return opts;
    const props = {};
    const val = (id) => { const el = u.$('#' + id); return el ? el.value.trim() : ''; };
    const expiry = Number(val('pubMsgExpiry') || 0);
    const format = val('pubPayloadFormat');
    const response = val('pubResponseTopic');
    const correlation = val('pubCorrelationData');
    const userProps = val('pubUserProps');
    if (expiry > 0) props.messageExpiryInterval = expiry;
    if (format !== '') props.payloadFormatIndicator = Number(format);
    if (response) props.responseTopic = response;
    if (correlation) props.correlationData = new TextEncoder().encode(correlation);
    if (userProps) {
      const parsed = {};
      userProps.split(/[,;]+/).forEach((pair) => {
        const idx = pair.indexOf('=');
        if (idx > 0) parsed[pair.slice(0, idx).trim()] = pair.slice(idx + 1).trim();
      });
      if (Object.keys(parsed).length) props.userProperties = parsed;
    }
    if (Object.keys(props).length) opts.properties = props;
    return opts;
  }

  function record(entry) {
    history.unshift(entry);
    if (history.length > 60) history.pop();
    u.storage.set('publish-history', history);
    renderHistory();
  }

  function renderHistory() {
    const body = u.$('#pubHistoryBody');
    if (!body) return;
    body.innerHTML = history.length ? history.map((h) =>
      '<tr><td class="mono tiny">' + u.escapeHtml(h.time) + '</td><td class="mono ellipsis">' + u.escapeHtml(h.topic) + '</td>' +
      '<td><span class="badge q' + h.qos + '">QoS ' + h.qos + '</span></td><td><span class="badge ' + (h.ok ? 'green' : 'red') + '">' + u.escapeHtml(h.status) + '</span></td>' +
      '<td class="mono">' + u.escapeHtml(h.rtt) + '</td></tr>'
    ).join('') : '<tr><td colspan="5" class="empty">暂无发布记录</td></tr>';
  }

  function setResult(status, packetId, rtt) {
    const set = (id, value) => { const el = u.$('#' + id); if (el) el.textContent = value; };
    set('pubResultAck', status);
    set('pubResultId', packetId == null ? '—' : String(packetId));
    set('pubResultQos', String(qos));
    set('pubResultRetain', !!(u.$('#pubRetain') && u.$('#pubRetain').checked) ? 'true' : 'false');
    set('pubResultRtt', rtt == null ? '—' : rtt + ' ms');
    const sel = u.$('[data-conn-select]');
    const profile = sel && L.connections.get(sel.value);
    set('pubResultNode', profile ? profile.name : '—');
    const badge = u.$('#pubResultAck');
    if (badge) badge.className = 'badge ' + (/失败|error/.test(status) ? 'red' : 'green');
  }

  async function publishOne() {
    const sel = u.$('#pubConnSelect') || u.$('[data-conn-select]');
    const connId = sel ? sel.value : L.connections.activeId();
    const topic = (u.$('#pubTopic') || {}).value || '';
    if (!topic.trim()) { u.toast('请填写 Topic', 'error'); return null; }
    let rec;
    try { rec = await L.connections.ensureConnected(connId); }
    catch (e) { return null; }
    const started = performance.now();
    const opts = publishOptions(rec.client.options.protocolVersion);
    const payload = buildPayload();
    const text = typeof payload === 'string' ? payload : new TextDecoder().decode(payload);
    const status = qos === 0 ? '已发送' : qos === 1 ? 'PUBACK 已确认' : 'PUBCOMP 已完成';
    return new Promise((resolve) => {
      rec.client.publish(topic, payload, opts, (err) => {
        const rtt = Math.round(performance.now() - started);
        if (err) {
          record({ time: u.now(), topic, qos, status: '失败', rtt: rtt + ' ms', ok: false });
          setResult('发布失败', null, rtt);
          u.toast('发布失败：' + err.message, 'error');
          resolve(null);
          return;
        }
        record({ time: u.now(), topic, qos, status, rtt: rtt + ' ms', ok: true });
        setResult(status, u.uid('pkt').slice(-6), rtt);
        if (L.subscriber) L.subscriber.addLocal({ topic, text, qos, retain: opts.retain, size: typeof payload === 'string' ? payload.length : payload.byteLength, conn: rec.profile.name });
        resolve(true);
      });
    });
  }

  function stopBurst() {
    if (burstTimer) { clearTimeout(burstTimer); burstTimer = null; }
    const btn = u.$('#btnBurst');
    if (btn) btn.textContent = '连续发布';
    const st = u.$('#burstStatus');
    if (st) st.textContent = '已停止';
  }

  function init() {
    renderHistory();
    u.$$('#pubQosCards .qos-card').forEach((b) => b.onclick = () => {
      qos = Number(b.dataset.qos);
      u.$$('#pubQosCards .qos-card').forEach((x) => x.classList.toggle('on', x === b));
    });
    u.$$('#pubPayloadTabs button').forEach((b) => b.onclick = () => {
      payloadMode = b.dataset.payload;
      u.$$('#pubPayloadTabs button').forEach((x) => x.classList.toggle('on', x === b));
      const el = u.$('#pubPayload'); if (el) el.value = payloadSamples[payloadMode] || '';
    });
    const btn = u.$('#btnPublish'); if (btn) btn.onclick = () => publishOne();
    const clear = u.$('#btnClearPublish'); if (clear) clear.onclick = () => { history.length = 0; u.storage.set('publish-history', []); renderHistory(); };
    const burst = u.$('#btnBurst');
    if (burst) burst.onclick = () => {
      if (burstTimer) { stopBurst(); return; }
      const count = Math.max(1, Number((u.$('#burstCount') || {}).value || 10));
      const gap = Math.max(0, Number((u.$('#burstInterval') || {}).value || 50));
      let sent = 0;
      burst.textContent = '停止发布';
      const step = async () => {
        if (!burstTimer) return;
        await publishOne();
        sent++;
        const st = u.$('#burstStatus'); if (st) st.textContent = '已发送 ' + sent + ' / ' + count;
        if (sent < count) burstTimer = setTimeout(step, gap);
        else stopBurst();
      };
      burstTimer = setTimeout(step, 0);
    };
  }

  L.publisher = { init, publishOne, stopBurst, getQos: () => qos };
})();
