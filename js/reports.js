(function () {
  const L = (window.Lab = window.Lab || {});
  const u = L.utils;
  let filter = 'all';

  function render() {
    const runs = L.qosLab.runs();
    const passed = runs.filter((r) => r.assertions && r.assertions.every((a) => a.ok));
    const set = (id, v) => { const el = u.$('#' + id); if (el) el.textContent = v; };
    set('reportTotal', runs.length); set('reportTotal2', runs.length);
    set('reportPassRate', runs.length ? (passed.length / runs.length * 100).toFixed(1) + '%' : '—');
    set('reportPassRate2', runs.length ? (passed.length / runs.length * 100).toFixed(1) + '%' : '—');
    set('reportAvgDuration', runs.length ? (runs.reduce((a, r) => a + Number(r.duration || 0), 0) / runs.length).toFixed(1) + 's' : '—');
    set('reportFailures', runs.length - passed.length); set('reportFailures2', runs.length - passed.length);

    const list = runs.filter((r) => {
      if (filter === 'pass') return r.assertions && r.assertions.every((a) => a.ok);
      if (filter === 'fail') return !(r.assertions && r.assertions.every((a) => a.ok));
      return true;
    });
    const rowsHTML = list.length ? list.slice(0, 60).map((r) => {
      const ok = r.assertions && r.assertions.every((a) => a.ok);
      return '<tr class="clickable" data-report="' + r.id + '">' +
        '<td class="mono tiny">' + u.escapeHtml(r.id) + '</td>' +
        '<td>' + u.escapeHtml((L.scenarios.defs[r.scenario] || {}).name || r.scenario) + '</td>' +
        '<td><span class="badge ' + (ok ? 'green' : 'red') + '">' + (ok ? '通过' : '失败') + '</span></td>' +
        '<td class="mono">' + (r.stats ? r.stats.sent + ' / ' + r.stats.received : '—') + '</td>' +
        '<td class="mono">' + (r.stats ? r.stats.duplicates + ' / ' + r.stats.lost : '—') + '</td>' +
        '<td class="mono">' + u.escapeHtml(r.duration) + 's</td>' +
        '<td class="small faint">' + u.escapeHtml(r.finishedAt) + '</td>' +
        '<td><button class="btn sm ghost" data-report-detail="' + r.id + '">详情</button></td></tr>';
    }).join('') : '<tr><td colspan="8" class="empty">暂无测试记录，先在 QoS 实验室运行一个场景。</td></tr>';

    ['overviewRunsBody', 'reportsBodyDetail'].forEach((id) => {
      const body = u.$('#' + id);
      if (!body) return;
      body.innerHTML = rowsHTML;
      u.$$('[data-report], [data-report-detail]', body).forEach((el) => el.onclick = () => {
        const r = runs.find((x) => x.id === (el.dataset.report || el.dataset.reportDetail));
        if (r) u.openDrawer('运行报告 · ' + r.id, '<pre class="json">' + u.escapeHtml(u.safeStringify(r)) + '</pre>');
      });
    });
  }

  function init() {
    render();
    const f = u.$('#reportFilter'); if (f) f.onchange = () => { filter = f.value; render(); };
    const exp = u.$('#btnExportAll'); if (exp) exp.onclick = () => L.subscriber.download('grovemq-lab-runs.json', L.qosLab.runs());
    u.bus.on('run:saved', render);
  }

  L.reports = { init, render };
})();
