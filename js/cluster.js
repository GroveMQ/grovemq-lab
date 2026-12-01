(function () {
  const L = (window.Lab = window.Lab || {});
  const u = L.utils;

  function init() {
    const btn = u.$('#clusterRunBtn');
    if (!btn) return;
    btn.onclick = async () => {
      const qos = Number((u.$('#clusterQos') || {}).value || 2);
      const scenario = qos === 0 ? 'qos0' : qos === 1 ? 'qos1' : 'qos2';
      const pub = (u.$('#clusterPubConn') || {}).value || L.connections.activeId();
      const sub = (u.$('#clusterSubConn') || {}).value || L.connections.activeId();
      const count = Math.max(1, Number((u.$('#clusterCount') || {}).value || 100));
      const bar = u.$('#clusterProgress');
      const setBar = (p) => { if (bar) bar.style.width = p + '%'; };
      btn.disabled = true; btn.textContent = '测试中…';
      setBar(0);
      const result = await L.qosLab.run({
        scenario, pubConnId: pub, subConnId: sub,
        topic: 'cluster/route/test', count, interval: 10, timeout: 10,
        category: '集群', silent: true,
        onProgress: (p, text) => {
          setBar(p);
          const st = u.$('#clusterStatus'); if (st) st.textContent = text;
        }
      });
      btn.disabled = false; btn.textContent = '运行跨节点路由测试';
      setBar(100);
      const passed = result.assertions.every((a) => a.ok);
      const set = (id, value) => { const el = u.$('#' + id); if (el) el.textContent = value; };
      set('clusterDelivery', result.stats.received + ' / ' + result.stats.sent + ' (' + Math.round(result.stats.received / result.stats.sent * 100) + '%)');
      set('clusterLatency', result.stats.avg + ' ms');
      set('clusterRoute', (L.connections.get(pub) || {}).name + ' → ' + (L.connections.get(sub) || {}).name);
      set('clusterVerdict', passed ? '跨节点 PUBLISH 路由正常' : '存在问题：' + (result.error || result.assertions.filter((a) => !a.ok).map((a) => a.label).join('、')));
      const badge = u.$('#clusterBadge'); if (badge) { badge.textContent = passed ? '通过' : '失败'; badge.className = 'badge ' + (passed ? 'green' : 'red'); }
      u.toast(passed ? '跨节点路由测试通过' : '跨节点路由测试未通过', passed ? '' : 'error');
    };
  }

  L.cluster = { init };
})();
