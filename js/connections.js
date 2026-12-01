(function () {
  const L = (window.Lab = window.Lab || {});
  const u = L.utils;
  const KEY = 'connections';
  const ACTIVE_KEY = 'activeConn';
  const LIVE_KEY = 'liveConnections';

  const DEFAULT_PROFILES = [
    { id: 'local', name: '本地 Broker', env: 'local', url: 'ws://localhost:8087/mqtt', clientId: 'lab-console-01', username: 'test', password: 'test', mqttVersion: 5, clean: true, keepalive: 60, sessionExpiry: 0, receiveMaximum: 0, willTopic: '', willPayload: '', willQos: 0, willRetain: false },
    { id: 'node2', name: '集群 Node-2', env: 'docker', url: 'ws://10.0.1.12:8083/mqtt', clientId: 'lab-console-02', username: 'test', password: 'test', mqttVersion: 5, clean: true, keepalive: 60, sessionExpiry: 0, receiveMaximum: 0, willTopic: '', willPayload: '', willQos: 0, willRetain: false },
    { id: 'staging', name: '预发布环境', env: 'k8s', url: 'wss://localhost:8084/mqtt', clientId: 'lab-console-stg', username: '', password: '', mqttVersion: 5, clean: true, keepalive: 60, sessionExpiry: 0, receiveMaximum: 0, willTopic: '', willPayload: '', willQos: 0, willRetain: false }
  ];

  let profiles = u.storage.get(KEY, null);
  if (!Array.isArray(profiles) || !profiles.length) profiles = DEFAULT_PROFILES.slice();
  const records = new Map();
  const ephemerals = [];
  let activeId = u.storage.get(ACTIVE_KEY, null);
  if (!get(activeId)) activeId = profiles[0].id;
  let editingId = activeId;
  let envFilter = 'all';

  function get(id) { return profiles.find((p) => p.id === id); }
  function record(id) { return records.get(id); }
  function defaultUrl(env) { return env === 'k8s' ? 'wss://localhost:8084/mqtt' : 'ws://localhost:8087/mqtt'; }
  function markLive(id, online) {
    let list = u.storage.get(LIVE_KEY, []);
    if (!Array.isArray(list)) list = [];
    if (online) { if (list.indexOf(id) === -1) list.push(id); }
    else list = list.filter((x) => x !== id);
    u.storage.set(LIVE_KEY, list);
  }
  function blankProfile() {
    return {
      name: '', env: envFilter === 'all' ? 'local' : envFilter, url: defaultUrl(envFilter),
      clientId: u.uid('lab'), mqttVersion: 5, clean: true, keepalive: 60,
      sessionExpiry: 0, receiveMaximum: 0,
      willTopic: '', willPayload: '', willQos: 0, willRetain: false
    };
  }
  function visibleProfiles() { return envFilter === 'all' ? profiles : profiles.filter((p) => p.env === envFilter); }

  function buildOptions(profile, overrides) {
    const o = Object.assign({}, overrides || {});
    const opts = {
      clientId: o.clientId || profile.clientId || u.uid('lab'),
      username: o.username !== undefined ? o.username : (profile.username || undefined),
      password: o.password !== undefined ? o.password : (profile.password || undefined),
      clean: o.clean !== undefined ? o.clean : profile.clean !== false,
      keepalive: o.keepalive || profile.keepalive || 60,
      reconnectPeriod: o.reconnectPeriod !== undefined ? o.reconnectPeriod : 4000,
      connectTimeout: o.connectTimeout || 10000,
      protocolVersion: Number(profile.mqttVersion) === 4 ? 4 : 5
    };
    if (opts.username === undefined) delete opts.username;
    if (opts.password === undefined) delete opts.password;
    if (profile.willTopic) {
      opts.will = {
        topic: profile.willTopic,
        payload: profile.willPayload || '',
        qos: Number(profile.willQos) || 0,
        retain: !!profile.willRetain
      };
    }
    if (opts.protocolVersion === 5) {
      const props = {};
      const expiry = o.sessionExpiry !== undefined ? o.sessionExpiry : profile.sessionExpiry;
      const receive = o.receiveMaximum !== undefined ? o.receiveMaximum : profile.receiveMaximum;
      if (expiry !== undefined && Number(expiry) > 0) props.sessionExpiryInterval = Number(expiry);
      if (receive !== undefined && Number(receive) > 0) props.receiveMaximum = Number(receive);
      if (Object.keys(props).length) opts.properties = props;
    }
    return opts;
  }

  function attachEvents(rec, client) {
    const meta = { connId: rec.profile.id, env: rec.profile.env, purpose: rec.purpose, hidden: rec.purpose === 'qos' };
    client.on('connect', (connack) => {
      rec.connected = true;
      rec.connack = connack || {};
      u.bus.emit('conn:status', { id: rec.profile.id, status: 'online', connack: rec.connack, name: rec.profile.name });
      renderList();
    });
    client.on('reconnect', () => {
      u.bus.emit('conn:status', { id: rec.profile.id, status: 'reconnecting', name: rec.profile.name });
      renderList();
    });
    client.on('offline', () => {
      rec.connected = false;
      u.bus.emit('conn:status', { id: rec.profile.id, status: 'offline', name: rec.profile.name });
      renderList();
    });
    client.on('close', () => {
      rec.connected = false;
      u.bus.emit('conn:status', { id: rec.profile.id, status: 'offline', name: rec.profile.name });
      renderList();
    });
    client.on('error', (err) => {
      rec.lastError = err && err.message ? err.message : String(err);
      u.bus.emit('conn:status', { id: rec.profile.id, status: 'error', error: rec.lastError, name: rec.profile.name });
      renderList();
    });
    client.on('packetsend', (packet) => u.bus.emit('packet', Object.assign({ direction: 'C → S', at: Date.now() }, meta, clonePacket(packet))));
    client.on('packetreceive', (packet) => u.bus.emit('packet', Object.assign({ direction: 'S → C', at: Date.now() }, meta, clonePacket(packet))));
    client.on('message', (topic, payload, packet) => {
      u.bus.emit('message', Object.assign({}, meta, {
        topic: topic,
        payload: payload,
        text: u.decodePayload(payload),
        qos: packet && packet.qos,
        retain: !!(packet && packet.retain),
        dup: !!(packet && packet.dup),
        packetId: packet && packet.packetId,
        properties: packet && packet.properties,
        at: Date.now()
      }));
    });
  }

  function clonePacket(packet) {
    const out = {};
    Object.keys(packet || {}).forEach((k) => {
      const v = packet[k];
      if (typeof Buffer !== 'undefined' && Buffer.isBuffer(v)) out.payloadBytes = v.length;
      else if (v instanceof Uint8Array) out.payloadBytes = v.length;
      else out[k] = v;
    });
    out.cmd = String(packet && packet.cmd || '').toUpperCase();
    return out;
  }

  function connectProfile(profile, overrides, purpose) {
    if (!profile || !profile.url) return Promise.reject(new Error('连接 URL 为空'));
    const opts = buildOptions(profile, overrides);
    const client = window.mqtt.connect(profile.url, opts);
    const rec = { profile, client, purpose: purpose || 'console', connected: false, connack: null, lastError: null };
    attachEvents(rec, client);
    return new Promise((resolve, reject) => {
      let done = false;
      const timer = setTimeout(() => {
        if (done) return;
        done = true;
        try { client.end(true); } catch (e) {}
        reject(new Error('连接超时（10s），请检查 WebSocket 地址与 Broker 配置'));
      }, 11000);
      client.once('connect', (connack) => {
        if (done) return;
        done = true; clearTimeout(timer); resolve(rec);
      });
      client.once('error', (err) => {
        if (done) return;
        done = true; clearTimeout(timer);
        try { client.end(true); } catch (e) {}
        reject(err);
      });
    });
  }

  function ensureConnected(id) {
    const existing = records.get(id);
    if (existing && existing.connected) return Promise.resolve(existing);
    if (existing && existing.connecting) return existing.connecting;
    const profile = get(id);
    if (!profile) return Promise.reject(new Error('未找到连接配置：' + id));
    const promise = connectProfile(profile, null, 'console').then((rec) => {
      records.set(id, rec);
      rec.connecting = null;
      markLive(id, true);
      renderList();
      u.bus.emit('conn:ready', { id });
      return rec;
    }).catch((err) => {
      existing && records.delete(id);
      markLive(id, false);
      u.toast('连接失败：' + err.message, 'error');
      throw err;
    });
    const holder = existing || { profile, connecting: null };
    holder.connecting = promise;
    records.set(id, holder);
    return promise;
  }

  function createEphemeral(profileId, clientId, overrides) {
    const profile = get(profileId);
    if (!profile) return Promise.reject(new Error('未找到连接配置：' + profileId));
    const merged = Object.assign({}, overrides || {}, { clientId: clientId || u.uid('lab-ephemeral') });
    return connectProfile(profile, merged, 'qos').then((rec) => {
      ephemerals.push(rec);
      return rec;
    });
  }

  function disconnect(id) {
    const rec = records.get(id);
    if (!rec || !rec.client) return;
    try { rec.client.end(true); } catch (e) {}
    records.delete(id);
    markLive(id, false);
    u.bus.emit('conn:status', { id, status: 'offline', name: rec.profile.name });
    renderList();
  }

  function deleteProfile(id) {
    const p = get(id);
    if (!p) { u.toast('未找到连接配置', 'error'); return; }
    if (!window.confirm('确定删除连接配置「' + p.name + '」吗？')) return;
    disconnect(id);
    profiles = profiles.filter((x) => x.id !== id);
    u.storage.set(KEY, profiles);
    if (activeId === id) activeId = profiles.length ? profiles[0].id : null;
    if (editingId === id) editingId = activeId || '__new__';
    u.storage.set(ACTIVE_KEY, activeId);
    markLive(id, false);
    if (L.subscriber && L.subscriber.removeByConn) L.subscriber.removeByConn(id);
    const out = u.$('#connTestResult'); if (out) out.textContent = '尚未测试连接';
    fillForm(activeId ? get(activeId) : blankProfile());
    renderList();
    populateSelects();
    u.toast('连接配置已删除');
  }

  function renderList() {
    const box = u.$('#connList');
    if (!box) return;
    const list = visibleProfiles();
    box.innerHTML = list.length ? list.map((p) => {
      const rec = records.get(p.id);
      const online = rec && rec.connected;
      const status = online ? '<span class="badge green">已连接</span>' : (rec && rec.lastError ? '<span class="badge red">连接失败</span>' : '<span class="badge gray">未连接</span>');
      return '<button class="conn-item ' + (p.id === activeId ? 'on' : '') + '" data-conn="' + u.escapeHtml(p.id) + '">' +
        '<div class="name"><i class="dot ' + (online ? 'green' : 'amber') + '"></i>' + u.escapeHtml(p.name) + ' ' + status + '</div>' +
        '<div class="meta">' + u.escapeHtml(p.url) + '</div>' +
        '<div class="tiny faint" style="margin-top:4px">MQTT ' + (Number(p.mqttVersion) === 4 ? '3.1.1' : '5.0') + ' · ' + u.escapeHtml(p.env) + '</div></button>';
    }).join('') : '<div class="empty">当前环境没有连接配置，点击「新建连接」添加。</div>';
    u.$$('[data-conn]', box).forEach((b) => b.onclick = () => selectProfile(b.dataset.conn));
  }

  function selectProfile(id) {
    editingId = id;
    activeId = id;
    u.storage.set(ACTIVE_KEY, id);
    fillForm(get(id));
    renderList();
    u.bus.emit('conn:active', { id, profile: get(id) });
  }

  function fillForm(p) {
    if (!p) return;
    const map = {
      connName: p.name, connUrl: p.url, connClientId: p.clientId, connUsername: p.username || '',
      connPassword: p.password || '', connKeepalive: p.keepalive || 60,
      connSessionExpiry: p.sessionExpiry || 0, connWillTopic: p.willTopic || '', connWillPayload: p.willPayload || ''
    };
    Object.keys(map).forEach((id) => { const el = u.$('#' + id); if (el) el.value = map[id]; });
    const ver = u.$('#connVersion'); if (ver) ver.value = String(p.mqttVersion || 5);
    const env = u.$('#connEnv'); if (env) env.value = p.env || 'local';
    const clean = u.$('#connClean'); if (clean) clean.checked = p.clean !== false;
    const wr = u.$('#connWillRetain'); if (wr) wr.checked = !!p.willRetain;
    const wq = u.$('#connWillQos'); if (wq) wq.value = String(p.willQos || 0);
    const title = u.$('#connTitle'); if (title) title.textContent = p.name || '连接配置';
  }

  function readForm() {
    const val = (id) => { const el = u.$('#' + id); return el ? el.value.trim() : ''; };
    return {
      id: editingId && editingId !== '__new__' ? editingId : u.uid('conn'),
      name: val('connName') || '未命名连接',
      env: val('connEnv') || 'local',
      url: val('connUrl'),
      clientId: val('connClientId') || u.uid('lab'),
      username: val('connUsername'),
      password: val('connPassword'),
      mqttVersion: Number(val('connVersion') || 5),
      clean: u.$('#connClean') ? u.$('#connClean').checked : true,
      keepalive: Number(val('connKeepalive') || 60),
      sessionExpiry: Number(val('connSessionExpiry') || 0),
      receiveMaximum: 0,
      willTopic: val('connWillTopic'),
      willPayload: val('connWillPayload'),
      willQos: Number(val('connWillQos') || 0),
      willRetain: u.$('#connWillRetain') ? u.$('#connWillRetain').checked : false
    };
  }

  function populateSelects() {
    u.$$('select[data-conn-select]').forEach((sel) => {
      const prev = sel.value;
      sel.innerHTML = profiles.map((p) => '<option value="' + u.escapeHtml(p.id) + '">' + u.escapeHtml(p.name) + '</option>').join('');
      if (prev && get(prev)) sel.value = prev;
      else if (activeId && get(activeId)) sel.value = activeId;
    });
    const traceFilter = u.$('#traceConnFilter');
    if (traceFilter) {
      const prev = traceFilter.value;
      traceFilter.innerHTML = '<option value="">全部连接</option>' + profiles.map((p) => '<option value="' + u.escapeHtml(p.id) + '">' + u.escapeHtml(p.name) + '</option>').join('');
      traceFilter.value = prev || '';
    }
    const count = u.$('#overviewConnections'); if (count) count.textContent = profiles.length;
  }

  function setEnv(env) {
    envFilter = env;
    const list = visibleProfiles();
    if (list.length && !list.some((p) => p.id === activeId)) selectProfile(list[0].id);
    renderList();
  }

  function init() {
    fillForm(get(activeId));
    renderList();
    populateSelects();

    const btnNew = u.$('#btnNewConn');
    if (btnNew) btnNew.onclick = () => { editingId = '__new__'; fillForm(blankProfile()); u.toast('请填写新连接参数后保存'); };
    const btnSave = u.$('#btnSaveConn');
    if (btnSave) btnSave.onclick = () => {
      const p = readForm();
      if (!p.url) { u.toast('请填写 WebSocket 地址', 'error'); return; }
      const idx = profiles.findIndex((x) => x.id === p.id);
      if (idx >= 0) profiles[idx] = p; else profiles.push(p);
      u.storage.set(KEY, profiles);
      editingId = p.id; activeId = p.id;
      u.storage.set(ACTIVE_KEY, p.id);
      renderList(); populateSelects(); fillForm(p);
      u.toast('连接配置已保存到本地');
    };
    const btnDelete = u.$('#btnDeleteConn');
    if (btnDelete) btnDelete.onclick = () => {
      if (!editingId || editingId === '__new__') { u.toast('请先保存新建的连接再删除', 'error'); return; }
      deleteProfile(editingId);
    };
    const btnTest = u.$('#btnTestConn');
    if (btnTest) btnTest.onclick = async () => {
      const p = readForm();
      const out = u.$('#connTestResult');
      if (out) out.innerHTML = '<span class="spin" style="border-color:#bdd8cc;border-top-color:#0f9d6e"></span> 正在连接…';
      try {
        const rec = await connectProfile(p, { clientId: u.uid('lab-test'), reconnectPeriod: 0 }, 'test');
        const code = rec.connack && rec.connack.reasonCode !== undefined ? rec.connack.reasonCode : 0;
        if (out) out.innerHTML = '<span class="badge green">CONNACK 成功</span> &nbsp; 原因码 ' + code + ' · Client ID ' + u.escapeHtml(rec.client.options.clientId);
        rec.client.end(true);
        u.toast('连接测试成功');
      } catch (err) {
        if (out) out.innerHTML = '<span class="badge red">连接失败</span> &nbsp; ' + u.escapeHtml(err.message);
        u.toast('连接失败：' + err.message, 'error');
      }
    };
    const btnToggle = u.$('#btnToggleConn');
    if (btnToggle) btnToggle.onclick = async () => {
      const rec = records.get(activeId);
      if (rec && rec.connected) { disconnect(activeId); u.toast('已断开连接'); return; }
      try { await ensureConnected(activeId); u.toast('已连接 ' + get(activeId).name); }
      catch (err) { u.toast('连接失败：' + err.message, 'error'); }
    };

    u.bus.on('conn:active', ({ profile }) => { if (profile) fillForm(profile); });
  }

  L.connections = {
    init, list: () => profiles.slice(), get, ensureConnected, createEphemeral, disconnect, deleteProfile,
    selectProfile, setEnv, populateSelects, renderList, activeId: () => activeId,
    getClient: (id) => records.get(id) && records.get(id).client,
    isOnline: (id) => !!(records.get(id) && records.get(id).connected),
    closeEphemerals: () => { ephemerals.slice().forEach((r) => { try { r.client.end(true); } catch (e) {} }); ephemerals.length = 0; }
  };
})();
