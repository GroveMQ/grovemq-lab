(function () {
  const L = (window.Lab = window.Lab || {});
  const listeners = Object.create(null);

  const bus = {
    on(evt, fn) {
      (listeners[evt] || (listeners[evt] = [])).push(fn);
      return () => bus.off(evt, fn);
    },
    off(evt, fn) {
      if (!listeners[evt]) return;
      listeners[evt] = listeners[evt].filter((f) => f !== fn);
    },
    emit(evt, payload) {
      (listeners[evt] || []).slice().forEach((fn) => {
        try { fn(payload); } catch (e) { console.error('[Lab bus]', evt, e); }
      });
    }
  };

  function $(sel, root) { return (root || document).querySelector(sel); }
  function $$(sel, root) { return Array.prototype.slice.call((root || document).querySelectorAll(sel)); }

  function escapeHtml(value) {
    return String(value == null ? '' : value).replace(/[&<>"']/g, (c) => ({
      '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
    }[c]));
  }

  function now() {
    const d = new Date();
    return d.toTimeString().slice(0, 8) + '.' + String(d.getMilliseconds()).padStart(3, '0');
  }

  function uid(prefix) {
    return (prefix || 'id') + '-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 7);
  }

  function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }

  function formatBytes(n) {
    if (n == null) return '—';
    if (n < 1024) return n + ' B';
    if (n < 1024 * 1024) return (n / 1024).toFixed(1) + ' KB';
    return (n / 1024 / 1024).toFixed(1) + ' MB';
  }

  function decodePayload(payload) {
    if (payload == null) return '';
    if (typeof payload === 'string') return payload;
    if (typeof Buffer !== 'undefined' && Buffer.isBuffer(payload)) return payload.toString('utf8');
    if (payload instanceof Uint8Array) return new TextDecoder('utf-8').decode(payload);
    return String(payload);
  }

  function hex(payload, limit) {
    let bytes;
    if (typeof Buffer !== 'undefined' && Buffer.isBuffer(payload)) bytes = payload;
    else if (payload instanceof Uint8Array) bytes = payload;
    else bytes = new TextEncoder().encode(String(payload == null ? '' : payload));
    const max = limit || bytes.length;
    return Array.prototype.slice.call(bytes, 0, max).map((b) => b.toString(16).padStart(2, '0')).join(' ').toUpperCase();
  }

  function safeStringify(obj) {
    try {
      return JSON.stringify(obj, (key, value) => {
        if (typeof Buffer !== 'undefined' && Buffer.isBuffer(value)) return '[Buffer ' + value.length + ' bytes]';
        if (value instanceof Uint8Array) return '[Uint8Array ' + value.length + ' bytes]';
        if (typeof value === 'function') return undefined;
        return value;
      }, 2);
    } catch (e) { return String(obj); }
  }

  const storage = {
    get(key, fallback) {
      try {
        const raw = localStorage.getItem('grovemq-lab.' + key);
        return raw == null ? fallback : JSON.parse(raw);
      } catch (e) { return fallback; }
    },
    set(key, value) {
      try { localStorage.setItem('grovemq-lab.' + key, JSON.stringify(value)); } catch (e) {}
    }
  };

  let toastTimer;
  function toast(message, kind) {
    const el = $('#toast');
    if (!el) return;
    el.textContent = message;
    el.className = 'toast on' + (kind === 'error' ? ' error-toast' : '');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { el.className = 'toast'; }, 2600);
  }

  function openDrawer(title, html) {
    const t = $('#drawerTitle'), b = $('#drawerBody');
    if (!t || !b) return;
    t.textContent = title;
    b.innerHTML = html;
    $('#drawer').classList.add('on');
    $('#drawerMask').classList.add('on');
  }
  function closeDrawer() {
    const d = $('#drawer'), m = $('#drawerMask');
    if (d) d.classList.remove('on');
    if (m) m.classList.remove('on');
  }

  function percentile(values, p) {
    if (!values.length) return 0;
    const arr = values.slice().sort((a, b) => a - b);
    const idx = Math.min(arr.length - 1, Math.ceil(arr.length * p) - 1);
    return arr[idx];
  }

  function option(list, selected) {
    return list.map((item) => {
      const value = typeof item === 'string' ? item : item.value;
      const label = typeof item === 'string' ? item : item.label;
      return '<option value="' + escapeHtml(value) + '"' + (String(value) === String(selected) ? ' selected' : '') + '>' + escapeHtml(label) + '</option>';
    }).join('');
  }

  L.utils = {
    bus, $, $$, escapeHtml, now, uid, sleep, formatBytes, decodePayload, hex,
    safeStringify, storage, toast, openDrawer, closeDrawer, percentile, option
  };
})();
