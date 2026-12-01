(function () {
  const L = (window.Lab = window.Lab || {});
  const u = L.utils;

  function go(view, title) {
    u.$$('.nav-item').forEach((n) => n.classList.toggle('active', n.dataset.view === view));
    u.$$('.view').forEach((v) => v.classList.toggle('active', v.id === 'view-' + view));
    const crumb = u.$('#crumbTitle');
    if (crumb) crumb.textContent = title || (u.$('.nav-item[data-view="' + view + '"]') || {}).dataset.title || view;
    try { history.replaceState(null, '', '#' + view); } catch (e) {}
    window.scrollTo({ top: 0, behavior: 'smooth' });
  }

  function setStatus(info) {
    const el = u.$('#brokerStatus');
    if (!el) return;
    const map = {
      online: ['green', 'Broker 已连接'],
      reconnecting: ['amber', '重连中…'],
      offline: ['amber', 'Broker 未连接'],
      error: ['red', '连接异常']
    };
    const cfg = map[info.status] || map.offline;
    el.innerHTML = '<i class="dot ' + cfg[0] + '"></i>' + cfg[1];
    el.title = info.error || info.name || '';
  }

  function init() {
    L.connections.init();
    L.subscriber.init();
    L.trace.init();
    L.publisher.init();
    L.scenarios.init();
    L.qosLab.init();
    L.a2a.init();
    L.reports.init();
    L.cluster.init();

    document.addEventListener('click', (e) => {
      const nav = e.target.closest('[data-view]');
      if (nav) { go(nav.dataset.view, nav.dataset.title); return; }
      const link = e.target.closest('[data-go]');
      if (link) go(link.dataset.go);
    });

    const env = u.$('#envSelect');
    if (env) env.onchange = () => {
      L.connections.setEnv(env.value);
      u.toast('环境已切换：' + env.selectedOptions[0].textContent);
    };

    const close = u.$('#drawerClose'), mask = u.$('#drawerMask');
    if (close) close.onclick = u.closeDrawer;
    if (mask) mask.onclick = u.closeDrawer;
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape') u.closeDrawer(); });

    u.bus.on('conn:status', setStatus);
    u.bus.on('conn:active', ({ profile }) => {
      const el = u.$('#brokerStatus');
      if (el && !L.connections.isOnline(profile.id)) setStatus({ status: 'offline', name: profile.name });
    });

    const hash = decodeURIComponent(location.hash.slice(1));
    if (hash && u.$('#view-' + hash)) go(hash);
    window.addEventListener('hashchange', () => {
      const v = decodeURIComponent(location.hash.slice(1));
      if (v && u.$('#view-' + v)) go(v);
    });
  }

  L.app = { init, go };
})();
