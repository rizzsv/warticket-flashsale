'use strict';
// Admin dashboard (W5-03). Everything is rendered with textContent: no server data is ever parsed as HTML.
(() => {
  const TOKEN_KEY = 'warticket.admin.token';
  const $ = (id) => document.getElementById(id);
  const pollMs = Number(document.body.dataset.pollMs) || 2000;
  let token = sessionStorage.getItem(TOKEN_KEY) || '';
  let eventId = document.body.dataset.eventId || '';
  let timer = null;
  let rateEdited = false;

  async function api(method, path, body) {
    const headers = {};
    if (token) headers.Authorization = 'Bearer ' + token;
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    const started = performance.now();
    const res = await fetch(path, { method, headers, cache: 'no-store', body: body === undefined ? undefined : JSON.stringify(body) });
    let data = null;
    try { data = await res.json(); } catch (_) { data = null; }
    return { status: res.status, data, headers: res.headers, ms: performance.now() - started };
  }

  const errMsg = (r) => (r.data && r.data.error ? r.data.error.code + ': ' + r.data.error.message : 'HTTP ' + r.status);
  const fmt = (n) => (n === null || n === undefined ? '–' : Number(n).toLocaleString('id-ID'));

  function setText(id, text) { $(id).textContent = text; }
  function cell(row, text, cls) { const td = document.createElement('td'); td.textContent = text; if (cls) td.className = cls; row.appendChild(td); return td; }
  function button(label, onClick, cls) { const b = document.createElement('button'); b.type = 'button'; b.textContent = label; if (cls) b.className = cls; b.addEventListener('click', onClick); return b; }
  function status(text, isError) { const s = $('status'); s.textContent = text; s.className = isError ? 'error' : ''; }
  function result(text, isError) { const s = $('action-result'); s.textContent = text; s.className = isError ? 'error' : ''; }

  function showLogin() {
    stopPolling();
    $('login-view').hidden = false; $('app-view').hidden = true; $('session').hidden = true;
  }

  async function showApp() {
    $('login-view').hidden = true; $('app-view').hidden = false; $('session').hidden = false;
    const events = await api('GET', '/v1/events?limit=100');
    if (events.status === 200 && events.data && Array.isArray(events.data.events)) {
      const sel = $('event-select');
      for (const ev of events.data.events) {
        const opt = document.createElement('option');
        opt.value = ev.id; opt.textContent = ev.name + ' (' + ev.status + ')';
        sel.appendChild(opt);
      }
      sel.value = eventId;
    }
    if (eventId) startPolling();
  }

  function stopPolling() { if (timer) { clearTimeout(timer); timer = null; } }
  function startPolling() { stopPolling(); rateEdited = false; refresh(); }

  async function refresh() {
    if (!eventId) return;
    try {
      const r = await api('GET', '/v1/admin/events/' + encodeURIComponent(eventId) + '/stats');
      if (r.status === 401) { sessionStorage.removeItem(TOKEN_KEY); token = ''; showLogin(); return; }
      if (r.status === 403) { status('403: hanya admin yang boleh melihat dashboard ini.', true); $('stats').hidden = true; return; }
      if (r.status !== 200) { status(errMsg(r), true); } else {
        render(r.data);
        status('Diperbarui ' + new Date().toLocaleTimeString('id-ID') + ' · ' + Math.round(r.ms) + ' ms · cache ' + (r.headers.get('X-Cache') || '?'), false);
      }
    } catch (e) {
      status('Gagal menghubungi API: ' + e.message, true);
    }
    timer = setTimeout(refresh, pollMs);
  }

  function render(s) {
    $('stats').hidden = false;
    setText('event-name', s.event.name);
    setText('event-meta', s.event.status + ' · sale ' + new Date(s.event.sale_starts_at).toLocaleString('id-ID') + ' – ' + new Date(s.event.sale_ends_at).toLocaleString('id-ID'));
    setText('t-stock', fmt(s.totals.redis_stock));
    setText('t-sold', fmt(s.totals.sold) + ' / ' + fmt(s.totals.quota));
    setText('t-held', fmt(s.totals.held_qty));
    setText('t-waiting', s.queue ? fmt(s.queue.waiting) : '–');
    setText('t-admitted', s.queue ? fmt(s.queue.admitted) : '–');
    setText('t-dlq', s.dlq.available ? fmt(s.dlq.total) : 'n/a');

    const cats = $('categories'); cats.replaceChildren();
    for (const c of s.categories) {
      const tr = document.createElement('tr');
      cell(tr, c.name); cell(tr, fmt(c.quota), 'num'); cell(tr, fmt(c.sold), 'num'); cell(tr, fmt(c.summary_tickets_sold), 'num');
      cell(tr, fmt(c.held_qty) + ' (' + fmt(c.held_reservations) + ' res.)', 'num'); cell(tr, fmt(c.redis_stock), 'num');
      const actions = cell(tr, '');
      actions.appendChild(button('Cek', () => reconcile(c, false), 'secondary'));
      actions.appendChild(document.createTextNode(' '));
      actions.appendChild(button('Perbaiki', () => reconcile(c, true)));
      cats.appendChild(tr);
    }

    const orders = $('orders'); orders.replaceChildren();
    for (const [st, n] of Object.entries(s.orders)) { const tr = document.createElement('tr'); cell(tr, st); cell(tr, fmt(n), 'num'); orders.appendChild(tr); }

    if (s.queue) {
      setText('queue-info', 'Menunggu ' + fmt(s.queue.waiting) + ' · admitted ' + fmt(s.queue.admitted) + ' · rate ' + fmt(s.queue.admit_rate) + '/detik' + (s.queue.rate_overridden ? ' (override admin)' : ' (default)') + (s.queue.sold_out ? ' · SOLD OUT' : ''));
      if (!rateEdited) $('rate').value = s.queue.admit_rate;
    } else { setText('queue-info', 'Waiting room tidak bisa dibaca.'); }

    const dlq = $('dlq'); dlq.replaceChildren();
    if (!s.dlq.available) { const tr = document.createElement('tr'); cell(tr, 'Broker tidak tersedia'); dlq.appendChild(tr); }
    for (const [q, n] of Object.entries(s.dlq.queues).sort()) {
      const tr = document.createElement('tr'); cell(tr, q); cell(tr, fmt(n), 'num');
      const source = q.replace(/\.dlq$/, '');
      const b = button('Replay', () => replay(source)); b.disabled = n === 0;
      cell(tr, '').appendChild(b);
      dlq.appendChild(tr);
    }

    const d = s.latest_discrepancy;
    setText('discrepancy', d ? new Date(d.detected_at).toLocaleString('id-ID') + ' · ' + d.action + ' (' + d.source + ') · kategori ' + d.category_id + ' · seharusnya ' + d.expected + ', Redis ' + (d.actual === null ? 'kosong' : d.actual) + (d.applied === null ? '' : ', ditulis ' + d.applied) : 'Belum ada selisih tercatat.');

    const w = $('warnings'); w.replaceChildren();
    for (const msg of s.warnings || []) { const li = document.createElement('li'); li.textContent = msg; w.appendChild(li); }
    setText('updated', 'Dihitung server ' + new Date(s.generated_at).toLocaleTimeString('id-ID') + ' (cache 1 detik)');
  }

  async function reconcile(c, fix) {
    if (fix && !confirm('Tulis nilai PostgreSQL ke stok Redis kategori ' + c.name + '?')) return;
    const r = await api('POST', '/v1/admin/categories/' + encodeURIComponent(c.id) + '/reconcile' + (fix ? '?fix=true' : ''));
    result(r.status === 200 ? 'Rekonsiliasi ' + c.name + ': ' + JSON.stringify(r.data) : errMsg(r), r.status !== 200);
  }

  async function replay(queue) {
    if (!confirm('Replay pesan DLQ ' + queue + '?')) return;
    const r = await api('POST', '/v1/admin/dlq/' + encodeURIComponent(queue) + '/replay');
    result(r.status === 200 ? 'Replay ' + queue + ': ' + r.data.replayed + ' pesan, sisa ' + r.data.remaining : errMsg(r), r.status !== 200);
  }

  $('rate').addEventListener('input', () => { rateEdited = true; });
  $('rate-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const r = await api('PUT', '/v1/admin/events/' + encodeURIComponent(eventId) + '/queue/admit-rate', { admit_rate: Number($('rate').value) });
    rateEdited = false;
    result(r.status === 200 ? 'ADMIT_RATE sekarang ' + r.data.admit_rate + '/detik' : errMsg(r), r.status !== 200);
  });

  $('login-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const f = new FormData(e.target);
    const r = await api('POST', '/v1/auth/login', { email: f.get('email'), password: f.get('password') });
    if (r.status !== 200) { alert(errMsg(r)); return; }
    token = r.data.access_token; sessionStorage.setItem(TOKEN_KEY, token);
    setText('who', f.get('email'));
    e.target.reset();
    showApp();
  });
  $('logout').addEventListener('click', () => { sessionStorage.removeItem(TOKEN_KEY); token = ''; showLogin(); });

  $('event-select').addEventListener('change', (e) => { $('event-id').value = e.target.value; });
  $('event-form').addEventListener('submit', (e) => {
    e.preventDefault();
    eventId = $('event-id').value.trim();
    const url = new URL(location.href); url.searchParams.set('event', eventId); history.replaceState(null, '', url);
    startPolling();
  });

  if (token) { showApp(); } else { showLogin(); }
})();
