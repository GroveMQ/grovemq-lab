(function () {
  const L = (window.Lab = window.Lab || {});
  const u = L.utils;
  let packets = [];
  let recording = true;

  function render() {
    const body = u.$('#traceBody');
    if (!body) return;
    const type = (u.$('#traceTypeFilter') || {}).value || '';
    const conn = (u.$('#traceConnFilter') || {}).value || '';
    const list = packets.filter((p) => (!type || p.cmd === type) && (!conn || p.connId === conn));
    const counter = u.$('#packetCount'); if (counter) counter.textContent = list.length + ' / ' + packets.length + ' 个报文';
    body.innerHTML = list.length ? list.slice(0, 200).map((p) => {
      const idx = packets.indexOf(p);
      const time = new Date(p.at).toTimeString().slice(0, 8) + '.' + String(new Date(p.at).getMilliseconds()).padStart(3, '0');
      return '<tr class="clickable" data-pkt="' + idx + '">' +
        '<td class="mono tiny">' + time + '</td>' +
        '<td class="small">' + u.escapeHtml(p.direction) + '</td>' +
        '<td><span class="badge ' + (/PUB/.test(p.cmd) ? 'amber' : /ACK/.test(p.cmd) ? 'blue' : 'gray') + '">' + u.escapeHtml(p.cmd) + '</span></td>' +
        '<td class="mono tiny">' + u.escapeHtml(p.connName || p.connId || '') + '</td>' +
        '<td class="mono">' + (p.messageId || p.packetId || '—') + '</td>' +
        '<td class="mono small">' + u.escapeHtml(p.topic || (p.reasonCode !== undefined ? '原因码 ' + p.reasonCode : '—')) + '</td>' +
        '<td>' + (p.qos !== undefined && p.qos !== null ? '<span class="badge q' + p.qos + '">' + p.qos + '</span>' : '—') + '</td></tr>';
    }).join('') : '<tr><td colspan="7" class="empty">尚未捕获到报文。连接 Broker 后，发布/订阅报文会显示在这里。</td></tr>';
    u.$$('[data-pkt]', body).forEach((tr) => tr.onclick = () => showDetail(packets[Number(tr.dataset.pkt)]));
  }

  function showDetail(p) {
    if (!p) return;
    const clone = Object.assign({}, p);
    delete clone.at; delete clone.direction; delete clone.connName; delete clone.hidden; delete clone.purpose; delete clone.env;
    const payload = clone.payloadBytes ? '载荷长度 ' + clone.payloadBytes + ' bytes' : '该报文无载荷';
    u.openDrawer('报文详情 · ' + p.cmd,
      '<div class="kv"><span class="k">时间</span><span class="mono">' + new Date(p.at).toLocaleString() + '</span>' +
      '<span class="k">方向</span><span>' + u.escapeHtml(p.direction) + '</span>' +
      '<span class="k">连接</span><span>' + u.escapeHtml(p.connName || p.connId || '') + '</span>' +
      '<span class="k">用途</span><span>' + u.escapeHtml(p.purpose || 'console') + '</span>' +
      '<span class="k">载荷</span><span>' + payload + '</span></div>' +
      '<h4>报文字段</h4><pre class="json">' + u.escapeHtml(u.safeStringify(clone)) + '</pre>');
  }

  function init() {
    u.bus.on('packet', (p) => {
      if (!recording) return;
      const profile = L.connections.get(p.connId);
      packets.unshift(Object.assign({}, p, { connName: profile ? profile.name : p.connId }));
      if (packets.length > 500) packets.pop();
      render();
    });
    const toggle = u.$('#traceToggle');
    if (toggle) toggle.onclick = () => {
      recording = !recording;
      toggle.textContent = recording ? '暂停抓包' : '开始抓包';
      toggle.classList.toggle('primary', !recording);
      u.toast(recording ? '报文捕获已恢复' : '报文捕获已暂停');
    };
    const clear = u.$('#btnClearTrace'); if (clear) clear.onclick = () => { packets = []; render(); };
    const exp = u.$('#btnExportTrace'); if (exp) exp.onclick = () => L.subscriber.download('packets.json', packets);
    const tf = u.$('#traceTypeFilter'); if (tf) tf.onchange = render;
    const cf = u.$('#traceConnFilter'); if (cf) cf.onchange = render;
    render();
  }

  L.trace = { init, render, packets: () => packets.slice() };
})();
