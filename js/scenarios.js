(function () {
  const L = (window.Lab = window.Lab || {});
  const u = L.utils;

  const defs = {
    qos0: { name: 'QoS 0 · 最多一次投递', category: 'QoS', expect: '允许有限丢失，不保证送达', desc: '验证单向发送、无确认链路下的投递行为；统计丢失与重复。', tags: ['QoS', 'PUBLISH'] },
    qos1: { name: 'QoS 1 · 至少一次投递', category: 'QoS', expect: '不丢失，允许重复', desc: '验证 PUBACK 确认链路、DUP 重传副本与业务消息完整性。', tags: ['QoS', 'PUBACK'] },
    qos2: { name: 'QoS 2 · 恰好一次投递', category: 'QoS', expect: '不丢失、不重复', desc: '验证 PUBREC / PUBREL / PUBCOMP 四次握手与 Packet ID 去重。', tags: ['QoS', '握手'] },
    downgrade: { name: 'QoS 降级协商', category: 'QoS', expect: '按 min(Pub QoS, Sub QoS) 投递', desc: '发布端 QoS 2、订阅端 QoS 1，检查有效 QoS 与确认语义。', tags: ['QoS', '降级'] },
    reconnect: { name: '断线重连与消息重传', category: '会话', expect: '持久会话恢复，消息不丢失', desc: '订阅端使用 clean=false + Session Expiry，断线期间离线消息在重连后补投。', tags: ['Session', 'DUP'] },
    ordering: { name: '消息顺序与重复检测', category: 'QoS', expect: '同会话内顺序一致', desc: '按序发送带序列号的载荷，检查乱序、重复与完整性。', tags: ['顺序', '去重'] },
    retained: { name: 'Retained 消息一致性', category: '协议基础', expect: '新订阅者立即收到保留消息', desc: '先发布 Retain 消息，再新建订阅，验证保留消息投递与清空语义。', tags: ['Retain'] },
    acl: { name: 'ACL 发布 / 订阅授权', category: '安全', expect: '越权Topic被拒绝', desc: '使用受限账号越权访问 Topic，检查 CONNACK / PUBACK 原因码与断连行为。', tags: ['ACL', 'TLS'] },
    route: { name: '跨节点消息路由', category: '集群', expect: '跨节点送达率 100%', desc: '发布端连接一个节点、订阅端连接另一个节点，验证 gRPC 路由与延迟。', tags: ['Cluster', 'gRPC'] },
    throughput: { name: '持续吞吐与延迟基线', category: '性能', expect: '达到设定速率且延迟可控', desc: '连续发布 N 条消息，统计平均延迟、P99 与实际吞吐。', tags: ['性能', 'P99'] }
  };

  const rows = [
    ['qos0', '今天 10:18', '通过'], ['qos1', '今天 09:56', '通过'], ['qos2', '今天 09:42', '通过'],
    ['downgrade', '昨天 16:22', '通过'], ['reconnect', '昨天 15:40', '通过'], ['ordering', '昨天 14:05', '失败'],
    ['retained', '11-28', '通过'], ['acl', '11-28', '通过'], ['route', '11-27', '通过'], ['throughput', '11-27', '通过']
  ];
  let category = '全部';

  function render() {
    const body = u.$('#scenariosBody');
    if (!body) return;
    const q = ((u.$('#scenarioSearch') || {}).value || '').trim().toLowerCase();
    const list = rows.filter((r) => {
      const d = defs[r[0]];
      return (category === '全部' || d.category === category) && (!q || (d.name + d.desc + d.tags.join(' ')).toLowerCase().includes(q));
    });
    const count = u.$('#scenarioCount'); if (count) count.textContent = list.length + ' 个用例';
    body.innerHTML = list.length ? list.map((r) => {
      const d = defs[r[0]];
      return '<tr><td><b style="font-weight:600">' + u.escapeHtml(d.name) + '</b></td>' +
        '<td><span class="badge ' + (d.category === 'QoS' ? 'violet' : d.category === '集群' ? 'blue' : 'gray') + '">' + u.escapeHtml(d.category) + '</span></td>' +
        '<td class="small muted">' + u.escapeHtml(d.desc) + '</td>' +
        '<td>' + d.tags.map((t) => '<span class="badge gray">' + u.escapeHtml(t) + '</span>').join(' ') + '</td>' +
        '<td class="small faint">' + r[1] + '</td><td><span class="badge ' + (r[2] === '通过' ? 'green' : 'red') + '">' + r[2] + '</span></td>' +
        '<td><button class="btn sm primary" data-run="' + r[0] + '">运行</button><button class="btn sm ghost" data-detail="' + r[0] + '">详情</button></td></tr>';
    }).join('') : '<tr><td colspan="7" class="empty">没有匹配的用例</td></tr>';
    u.$$('[data-run]', body).forEach((b) => b.onclick = () => {
      if (L.qosLab) L.qosLab.selectScenario(b.dataset.run);
      L.app.go('qos');
      u.toast('已载入用例：' + defs[b.dataset.run].name);
    });
    u.$$('[data-detail]', body).forEach((b) => b.onclick = () => {
      const d = defs[b.dataset.detail];
      u.openDrawer(d.name,
        '<div class="kv"><span class="k">分类</span><span>' + d.category + '</span>' +
        '<span class="k">期望</span><span>' + u.escapeHtml(d.expect) + '</span>' +
        '<span class="k">标签</span><span>' + d.tags.map((t) => '<span class="code-inline">' + u.escapeHtml(t) + '</span>').join(' ') + '</span></div>' +
        '<h4>覆盖点</h4><p class="small muted">' + u.escapeHtml(d.desc) + '</p>' +
        '<div class="row" style="margin-top:18px"><button class="btn primary sm" data-run-detail="' + b.dataset.detail + '">在 QoS 实验室运行</button></div>');
      const run = u.$('[data-run-detail]');
      if (run) run.onclick = () => { u.closeDrawer(); if (L.qosLab) L.qosLab.selectScenario(run.dataset.runDetail); L.app.go('qos'); };
    });
  }

  function init() {
    render();
    const search = u.$('#scenarioSearch'); if (search) search.oninput = render;
    u.$$('#catChips .chip-cat').forEach((b) => b.onclick = () => {
      u.$$('#catChips .chip-cat').forEach((x) => x.classList.remove('on'));
      b.classList.add('on'); category = b.dataset.cat; render();
    });
    const btn = u.$('#btnNewScenario'); if (btn) btn.onclick = () => u.toast('自定义用例编辑将在后续版本开放', 'error');
  }

  L.scenarios = { init, defs, render };
})();
