'use strict';
(() => {
  const POLL_MS = 2000;
  const META_MS = 30000;
  const LOG_PAGE = 50;
  const VIEWS = ['overview', 'stations', 'irrigations', 'operators', 'logs', 'weather'];
  const $ = (id) => document.getElementById(id);

  function el(tag, attrs = {}, ...children) {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(attrs)) {
      if (value === null || value === undefined || value === false) continue;
      if (key === 'class') node.className = value;
      else if (key === 'title') node.title = value;
      else if (key.startsWith('on') && typeof value === 'function') node.addEventListener(key.slice(2), value);
      else if (value === true) node.setAttribute(key, '');
      else node.setAttribute(key, value);
    }
    for (const child of children.flat()) {
      if (child === null || child === undefined || child === false) continue;
      node.append(child instanceof Node ? child : document.createTextNode(String(child)));
    }
    return node;
  }
  const chip = (text, cls = '') => el('span', { class: `chip ${cls}` }, text);
  const dash = (value) => (value === null || value === undefined || value === '' ? '–' : value);
  const requester = (id) => ({ CENTRAL: 'Admin', LOCAL: 'Station menu' }[id] || dash(id));
  const num = (value, digits = 1) => (typeof value === 'number' ? value.toFixed(digits) : '–');

  const STATUS = {
    AVAILABLE: ['Available', 'ok'],
    WATERING: ['Watering', 'ok blink'],
    LEAK: ['Leak', 'bad'],
    OUT_OF_SERVICE: ['Out of Service', 'warn'],
    DISCONNECTED: ['Disconnected', 'off'],
    AUTHORIZED: ['Authorised', 'info'],
    ENDED: ['Ended', 'off'],
    DENIED: ['Denied', 'bad'],
  };
  const statusChip = (status) => {
    const [label, cls] = STATUS[status] || [status, ''];
    return chip(label, cls);
  };
  const REASONS = {
    WS_DISCONNECTED: 'the station is disconnected',
    WS_LEAK: 'the station has a leak',
    WS_OUT_OF_SERVICE: 'the station is out of service (blocked)',
    WS_BUSY: 'the station is already watering',
    OPERATOR_INACTIVE: 'the operator is disabled',
    ENGINE_BLOCKED: 'the Engine is blocked',
    ENGINE_FAILED: 'the Engine reported a failure',
    MONITOR_UNAVAILABLE: 'the Monitor is unavailable',
    WEATHER_ALERT: 'a WM_W weather alert (frost or rain) holds the station',
    DURATION: 'time limit reached',
    TARGET_VOLUME: 'target volume reached',
    MANUAL: 'stopped manually',
    LEAK: 'leak detected',
    BLOCKED: 'station blocked',
    DISCONNECTED: 'station disconnected',
    CENTRAL_RESTART: 'Central restarted',
    NO_ACTIVE_KEY: 'no active key',
    WATERING: 'already watering',
    OUT_OF_SERVICE: 'blocked',
  };
  const reasonText = (code) => (code ? REASONS[code] || code.replaceAll('_', ' ').toLowerCase() : '');
  const OUTCOME_CLS = { ALERT: 'bad', FAILURE: 'warn', SUCCESS: 'ok', INFO: 'info' };

  function when(iso) {
    if (!iso) return '–';
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    const seconds = Math.round((Date.now() - date.getTime()) / 1000);
    if (seconds < 5) return 'just now';
    if (seconds < 90) return `${seconds} s ago`;
    if (seconds < 5400) return `${Math.round(seconds / 60)} min ago`;
    return date.toLocaleString();
  }
  const clock = (iso) => {
    const date = new Date(iso);
    return Number.isNaN(date.getTime()) ? dash(iso) : date.toLocaleString();
  };
  function mode(r) {
    if (r.duration_seconds) return `${r.duration_seconds} s`;
    if (r.target_volume_liters) return `${r.target_volume_liters} L`;
    return 'until stopped';
  }
  function fillRows(tbody, rows, columns, emptyText) {
    tbody.replaceChildren(...(rows.length ? rows
      : [el('tr', {}, el('td', { colspan: String(columns), class: 'empty' }, emptyText))]));
  }
  function setOptions(select, values, allLabel) {
    const current = select.value;
    select.replaceChildren(el('option', { value: '' }, allLabel), ...values.map((v) => el('option', { value: v }, v)));
    select.value = values.includes(current) ? current : '';
  }

  function toast(text, kind = 'ok', detail = '') {
    const node = el('div', { class: `toast ${kind}` }, el('strong', {}, text), detail ? el('div', { class: 'small' }, detail) : null);
    $('toasts').append(node);
    setTimeout(() => node.remove(), kind === 'ok' ? 4000 : 7000);
  }
  for (const button of document.querySelectorAll('dialog [data-close]')) {
    button.addEventListener('click', () => button.closest('dialog').close());
  }
  function confirmAction(title, text, okText) {
    return new Promise((resolve) => {
      const dialog = $('confirm-dialog');
      $('confirm-title').textContent = title;
      $('confirm-text').textContent = text;
      $('confirm-ok').textContent = okText;
      let answered = false;
      const form = $('confirm-form');
      const onSubmit = (event) => {
        event.preventDefault();
        answered = true;
        dialog.close();
      };
      form.addEventListener('submit', onSubmit, { once: true });
      dialog.addEventListener('close', () => {
        form.removeEventListener('submit', onSubmit);
        resolve(answered);
      }, { once: true });
      dialog.showModal();
    });
  }

  async function api(path) {
    const response = await fetch(`/api/v1/${path}`, { headers: { Accept: 'application/json' }, cache: 'no-store' });
    let body = null;
    try { body = await response.json(); } catch { body = null; }
    return { ok: response.ok, status: response.status, body };
  }
  async function send(method, path, body) {
    const response = await fetch(path, {
      method,
      headers: { Accept: 'application/json', 'Content-Type': 'application/json', 'X-WM-Front': '1' },
      body: body === undefined ? undefined : JSON.stringify(body),
      credentials: 'same-origin',
    });
    let data = null;
    try { data = await response.json(); } catch { data = null; }
    return { ok: response.ok, status: response.status, body: data || {} };
  }

  const state = { signedIn: false, meta: null, metaAt: 0, stations: [], logs: { entries: [], older: false, key: '' },
    openLogs: new Set(), rendered: new Map() };
  function changed(part, data) {
    const text = JSON.stringify([state.signedIn, data]);
    if (state.rendered.get(part) === text) return false;
    state.rendered.set(part, text);
    return true;
  }

  function applySession(signedIn) {
    state.signedIn = signedIn;
    document.body.classList.toggle('admin', signedIn);
    $('sign-in').hidden = signedIn;
    $('sign-out').hidden = !signedIn;
    $('who').hidden = !signedIn;
    $('nav-note').textContent = signedIn ? 'Signed in: station controls are enabled.'
      : 'Read-only view. Sign in as admin to control stations.';
    state.rendered.clear();
    renderStations(state.stations);
    refresh();
  }
  async function checkSession() {
    try {
      const res = await fetch('/session', { cache: 'no-store' });
      applySession(Boolean((await res.json()).signedIn));
    } catch {
      applySession(false);
    }
  }
  $('sign-in').addEventListener('click', () => {
    $('signin-error').textContent = '';
    $('signin-token').value = '';
    $('signin-dialog').showModal();
  });
  $('signin-form').addEventListener('submit', async (event) => {
    event.preventDefault();
    const res = await send('POST', '/session', { token: $('signin-token').value });
    $('signin-token').value = '';
    if (res.ok) {
      $('signin-dialog').close();
      applySession(true);
      toast('Signed in as admin');
      return;
    }
    $('signin-error').textContent = {
      read_only_token: 'That is the read-only token. Use the Central admin token.',
      wrong_token: 'Wrong admin token.',
      too_many_attempts: 'Too many failed attempts. Wait 5 minutes and try again.',
      api_central_unreachable: 'Central is unreachable, so the token cannot be checked.',
    }[res.body.error] || `Sign-in failed (${res.body.error || res.status}).`;
  });
  $('sign-out').addEventListener('click', async () => {
    await send('DELETE', '/session');
    applySession(false);
    toast('Signed out', 'info');
  });

  function explainFailure(res) {
    const results = res.body.results || [];
    const reason = results.find((r) => r.reason)?.reason;
    if (reason) return `Central denied it: ${reasonText(reason)}.`;
    if (res.status === 401) return 'Your admin session expired. Sign in again.';
    if (res.body.error === 'api_central_unreachable') return 'Central is unreachable.';
    return res.body.error || `HTTP ${res.status}`;
  }
  async function act(label, method, path, body) {
    const res = await send(method, path, body);
    if (res.ok) toast(label, 'ok');
    else {
      toast(`${label}: not done`, 'bad', explainFailure(res));
      if (res.status === 401) applySession(false);
    }
    refresh();
  }

  $('ttl-form').addEventListener('submit', async (event) => {
    event.preventDefault();
    const seconds = Number($('ttl-input').value);
    await act(`Token lifetime set to ${seconds} s`, 'PUT', '/api/v1/security/token-ttl', { seconds });
    $('ttl-input').value = '';
  });

  function renderSecurity(res) {
    if (!res || !res.ok) return;
    const sec = res.body || {};
    $('token-ttl').textContent = typeof sec.token_ttl_seconds === 'number'
      ? `lifetime ${sec.token_ttl_seconds} s` : 'lifetime –';
    const reg = sec.registry || {};
    $('services-state').textContent = `API_Central ${sec.api_central?.running === false ? 'stopped' : 'running'} · `
      + `WM_Registry ${reg.configured === false ? 'not configured' : reg.running ? 'running' : 'stopped'}`;
  }

  let startTarget = null;
  let startMode = 'duration';
  const PRESETS = { duration: [[30, '30 s'], [60, '1 min'], [300, '5 min'], [900, '15 min']], volume: [[1, '1 L'], [5, '5 L'], [20, '20 L'], [50, '50 L']] };
  function setStartMode(next) {
    startMode = next;
    for (const b of $('start-mode').querySelectorAll('button')) b.setAttribute('aria-pressed', String(b.dataset.mode === next));
    $('start-amount-field').hidden = next === 'manual';
    $('start-amount-label').textContent = next === 'volume' ? 'Target volume (litres)' : 'Duration (seconds)';
    $('start-amount').step = next === 'volume' ? '0.1' : '1';
    $('start-amount').value = next === 'volume' ? '5' : '60';
    $('start-presets').replaceChildren(...(PRESETS[next] || []).map(([value, text]) =>
      el('button', { type: 'button', class: 'btn sm', onclick: () => { $('start-amount').value = String(value); } }, text)));
  }
  for (const b of $('start-mode').querySelectorAll('button')) b.addEventListener('click', () => setStartMode(b.dataset.mode));
  function openStart(station, title) {
    startTarget = station.station_id;
    $('start-title').textContent = title || `Start irrigation on ${station.station_id}`;
    $('start-error').textContent = '';
    setStartMode('duration');
    $('start-dialog').showModal();
  }
  $('start-form').addEventListener('submit', async (event) => {
    event.preventDefault();
    let body = {};
    if (startMode !== 'manual') {
      const amount = Number($('start-amount').value);
      if (!(amount > 0) || (startMode === 'duration' && !Number.isInteger(amount))) {
        $('start-error').textContent = startMode === 'duration' ? 'Enter a whole number of seconds above 0.' : 'Enter a volume above 0.';
        return;
      }
      body = startMode === 'duration' ? { duration_seconds: amount } : { target_volume_liters: amount };
    }
    $('start-dialog').close();
    if (startTarget === 'all') {
      await actAll('Irrigation started', 'POST', '/api/v1/stations/all/irrigation', body);
      return;
    }
    await act(`Irrigation started on ${startTarget}`, 'POST', `/api/v1/stations/${startTarget}/irrigation`, body);
  });

  const plural = (n, word) => `${n} station${n === 1 ? '' : 's'}${word ? ` ${word}` : ''}`;
  function resultDone(r) {
    return r.accepted === true || r.status === 'AUTHORIZED';
  }
  async function actAll(label, method, path, body) {
    const res = await send(method, path, body);
    const results = res.body.results || [];
    const done = results.filter(resultDone);
    const left = results.filter((r) => !resultDone(r));
    const detail = left.map((r) => `${r.station_id}: ${reasonText(r.reason) || 'refused'}`).join(' · ');
    if (res.ok) toast(`${label}: ${done.length} of ${results.length} stations`, left.length ? 'info' : 'ok', detail);
    else {
      toast(`${label}: not done`, 'bad', detail || explainFailure(res));
      if (res.status === 401) applySession(false);
    }
    refresh();
  }
  function bulkActions() {
    const all = state.stations;
    const count = (pred) => all.filter(pred).length;
    const available = count((s) => s.status === 'AVAILABLE' && !s.irrigation);
    const watering = count((s) => Boolean(s.irrigation));
    const blocked = count((s) => s.activation === 'BLOCKED');
    const notBlocked = all.length - blocked;
    const withKey = count((s) => s.key?.state === 'ACTIVE');
    return [
      ['Irrigation', [
        { text: 'Start irrigation on all available stations…', note: plural(available, 'available'),
          enabled: available > 0, why: 'No station is available',
          run: () => openStart({ station_id: 'all' }, `Start irrigation on ${plural(available, 'available')}`) },
        { text: 'Stop all irrigations', note: plural(watering, 'watering'), enabled: watering > 0,
          why: 'No irrigation in progress',
          run: async () => {
            if (await confirmAction(`Stop all ${watering} irrigation${watering === 1 ? '' : 's'}?`,
              'Every station that is watering stops now.', 'Stop all')) {
              actAll('Irrigations stopped', 'DELETE', '/api/v1/stations/all/irrigation');
            }
          } },
      ]],
      ['Activation', [
        { text: 'Block all stations', note: `${plural(notBlocked)} not blocked`, danger: true,
          enabled: notBlocked > 0, why: 'All stations are already blocked',
          run: async () => {
            if (await confirmAction(`Block all ${all.length} stations?`,
              `Every station goes out of service${watering ? ` and ${watering} running irrigation${watering === 1 ? '' : 's'} end now` : ''}. ` +
              'Use "Activate all stations" to bring them back.', 'Block all stations')) {
              actAll('Stations blocked', 'PUT', '/api/v1/stations/all/activation', { state: 'BLOCKED' });
            }
          } },
        { text: 'Activate all stations', note: plural(blocked, 'blocked'), enabled: blocked > 0,
          why: 'No station is blocked',
          run: () => actAll('Stations activated', 'PUT', '/api/v1/stations/all/activation', { state: 'ACTIVE' }) },
      ]],
      ['Security', [
        { text: 'Restore keys of all stations', note: plural(withKey, 'with a key'), danger: true,
          enabled: withKey > 0, why: 'No station has an active key',
          run: async () => {
            if (await confirmAction('Restore the keys of all stations?',
              'Every station is disconnected now and its encryption key is revoked; running irrigations end. ' +
              'Each Monitor must authenticate again (Monitor page → Authenticate) to get a new key.', 'Restore all keys')) {
              actAll('Keys restored', 'DELETE', '/api/v1/stations/all/key');
            }
          } },
      ]],
    ];
  }
  function closeBulkMenus(except) {
    for (const host of document.querySelectorAll('[data-bulk-host]')) {
      const menu = host.querySelector('.bulk-menu');
      if (menu && menu !== except && !menu.hidden) {
        menu.hidden = true;
        host.querySelector('button[aria-haspopup]').setAttribute('aria-expanded', 'false');
      }
    }
  }
  function mountBulkMenu(host) {
    const menu = el('div', { class: 'bulk-menu', role: 'menu', hidden: true });
    const toggle = el('button', { type: 'button', class: 'btn sm', 'aria-haspopup': 'menu', 'aria-expanded': 'false' },
      'All stations ▾');
    const open = () => {
      closeBulkMenus(menu);
      menu.replaceChildren(...bulkActions().map(([title, items]) => el('div', { class: 'bulk-group', role: 'group', 'aria-label': title },
        el('div', { class: 'bulk-group-title' }, title),
        ...items.map((item) => el('button', {
          type: 'button', role: 'menuitem', class: `bulk-item${item.danger ? ' danger' : ''}`,
          disabled: !item.enabled, title: item.enabled ? null : item.why,
          onclick: () => { close(); item.run(); },
        }, item.text, el('small', {}, item.note))))));
      menu.hidden = false;
      toggle.setAttribute('aria-expanded', 'true');
      menu.querySelector('.bulk-item:not(:disabled)')?.focus();
    };
    const close = () => {
      menu.hidden = true;
      toggle.setAttribute('aria-expanded', 'false');
    };
    toggle.addEventListener('click', (event) => {
      event.stopPropagation();
      if (menu.hidden) open(); else close();
    });
    menu.addEventListener('click', (event) => event.stopPropagation());
    menu.addEventListener('keydown', (event) => {
      const items = [...menu.querySelectorAll('.bulk-item:not(:disabled)')];
      const index = items.indexOf(document.activeElement);
      if (event.key === 'Escape') { close(); toggle.focus(); }
      else if (event.key === 'ArrowDown' && items.length) { event.preventDefault(); items[(index + 1) % items.length].focus(); }
      else if (event.key === 'ArrowUp' && items.length) { event.preventDefault(); items[(index - 1 + items.length) % items.length].focus(); }
    });
    host.replaceChildren(toggle, menu);
  }
  for (const host of document.querySelectorAll('[data-bulk-host]')) mountBulkMenu(host);
  document.addEventListener('click', () => closeBulkMenus(null));
  document.addEventListener('keydown', (event) => { if (event.key === 'Escape') closeBulkMenus(null); });

  function stationActions(s) {
    if (!state.signedIn) return null;
    const id = s.station_id;
    const button = (text, cls, enabled, why, onclick) =>
      el('button', { type: 'button', class: `btn sm ${cls}`, disabled: !enabled, title: enabled ? null : why, onclick }, text);
    const blocked = s.activation === 'BLOCKED';
    return el('div', { class: 'actions' },
      button('Start irrigation', 'primary', s.status === 'AVAILABLE' && !s.irrigation,
        `Only an available station can start (now: ${(STATUS[s.status] || [s.status])[0]})`, () => openStart(s)),
      button('Stop', '', Boolean(s.irrigation), 'No irrigation in progress', async () => {
        if (await confirmAction(`Stop the irrigation on ${id}?`, 'The station stops watering now.', 'Stop irrigation')) {
          act(`Irrigation stopped on ${id}`, 'DELETE', `/api/v1/stations/${id}/irrigation`);
        }
      }),
      blocked
        ? button('Activate', '', s.connected, 'The station must be connected to be activated',
          () => act(`${id} activated`, 'PUT', `/api/v1/stations/${id}/activation`, { state: 'ACTIVE' }))
        : button('Block', 'warn', true, '', async () => {
          if (await confirmAction(`Block ${id}?`, 'The station goes out of service. A running irrigation ends now.', 'Block station')) {
            act(`${id} blocked`, 'PUT', `/api/v1/stations/${id}/activation`, { state: 'BLOCKED' });
          }
        }),
      button('Restore keys', 'danger', s.key?.state === 'ACTIVE', 'The station has no active key', async () => {
        if (await confirmAction(`Restore the keys of ${id}?`,
          'Its encryption key is revoked and the station goes offline at once. It must authenticate again from its Monitor to get a new key.',
          'Restore keys')) {
          act(`Keys of ${id} restored`, 'DELETE', `/api/v1/stations/${id}/key`);
        }
      }));
  }

  function renderTiles(summary, events) {
    const by = summary.overview?.by_status || {};
    const ops = summary.operators || {};
    const audit = summary.audit || {};
    const tiles = [
      ['Registered stations', summary.overview?.stations ?? 0, ''],
      ['Connected', summary.overview?.monitors_connected ?? 0, ''],
      ['Watering', by.WATERING ?? 0, by.WATERING ? 'info' : ''],
      ['Leak', by.LEAK ?? 0, by.LEAK ? 'bad' : ''],
      ['Out of service', by.OUT_OF_SERVICE ?? 0, by.OUT_OF_SERVICE ? 'warn' : ''],
      ['Operators online', `${ops.online ?? 0} of ${ops.seen ?? 0}`, ''],
      ['Alerts logged', audit.ALERT ?? 0, audit.ALERT ? 'bad' : ''],
    ];
    $('tiles').replaceChildren(...tiles.map(([label, value, cls]) =>
      el('div', { class: `tile ${cls}` }, el('div', { class: 'label' }, label), el('div', { class: 'value' }, value))));
    $('nav-stations').textContent = summary.overview?.stations ?? '';
    $('nav-irrigations').textContent = summary.overview?.live_irrigations || '';
    $('nav-operators').textContent = ops.online || '';
    $('nav-logs').textContent = audit.ALERT || '';
    if (events) renderLogList($('overview-problems'), events, 'No failures or alerts recorded.');
  }

  function renderOverviewStations(stations) {
    state.stations = stations;
    const box = $('overview-stations');
    if (!stations.length) {
      box.replaceChildren(el('p', { class: 'muted' }, 'No stations registered yet.'));
      return;
    }
    box.replaceChildren(...stations.map((s) => el('a', { class: `mini s-${s.status}`, href: '#stations' },
      el('span', { class: 'dot' }), el('strong', { class: 'mono' }, s.station_id),
      el('span', { class: 'faint small' }, dash(s.location)), statusChip(s.status),
      s.weather?.held ? chip(`weather: ${s.weather.reason || 'alert'}`, 'warn') : null)));
  }

  function tokenText(t) {
    if (!t || !t.state || t.state === 'NONE') return 'none issued';
    if (t.state === 'EXPIRED') return `EXPIRED at ${clock(t.expires_at)}`;
    const ttl = typeof t.ttl_seconds === 'number' ? ` (lifetime ${t.ttl_seconds} s)` : '';
    return `valid · ${Math.round(t.seconds_left)} s left${ttl}`;
  }

  function stationCard(s) {
    const key = s.key || {};
    const reg = s.registration || {};
    const irrigation = s.irrigation;
    const facts = [
      ['Location', dash(s.location)],
      ['Water supplied', typeof s.total_volume_liters === 'number' ? `${num(s.total_volume_liters, 2)} L` : '0.00 L'],
      ['Connection', s.connected ? 'Connected' : 'Disconnected'],
      ['Activation', s.activation === 'BLOCKED' ? 'Blocked by admin' : 'Active'],
      ['Weather', s.weather?.held
        ? `WM_W alert at ${s.weather.location}: ${s.weather.reason} (since ${when(s.weather.raised_at)})${s.status === 'WATERING' ? ' · out of service once this irrigation ends' : ''}`
        : 'OK (no WM_W alert)'],
      ['Encryption key', key.state === 'NONE' || !key.state ? 'none yet' : `AES v${key.key_version} · ${key.state === 'ACTIVE' ? 'active' : 'revoked'}`],
      ['Registered', reg.registered_at ? clock(reg.registered_at) : '–'],
      ['Auth token', tokenText(s.token)],
    ];
    return el('article', { class: `station s-${s.status}` },
      el('header', {},
        el('span', { class: 'dot' }),
        el('h3', { class: 'mono' }, s.station_id),
        el('div', { class: 'grow' }),
        statusChip(s.status),
        s.weather?.held ? chip('weather hold', 'warn') : null),
      el('dl', { class: 'facts' }, facts.flatMap(([k, v]) => [el('dt', {}, k), el('dd', {}, v)])),
      irrigation ? el('div', { class: 'irrigation-now' },
        el('div', {}, el('strong', {}, 'Irrigation in progress'), ` · by ${requester(irrigation.operator_id)} · ${mode(irrigation)}`),
        el('div', { class: 'meters' },
          el('span', {}, `${typeof irrigation.elapsed_seconds === 'number' ? Math.round(irrigation.elapsed_seconds) : 0} s`),
          el('span', {}, `${num(irrigation.volume_liters, 2)} L`),
          el('span', {}, `${num(irrigation.flow_rate_lpm)} L/min`))) : null,
      s.fault ? el('div', { class: 'fault' }, `Fault: ${s.fault}`) : null,
      s.crypto_error ? el('div', { class: 'alert-line' }, s.crypto_error) : null,
      !s.connected ? el('div', { class: 'warn-line' }, `WS ${s.station_id} not available. WS out of service.`) : null,
      stationActions(s),
      el('a', { class: 'link small', href: `#logs?ws_id=${encodeURIComponent(s.station_id)}` }, `Logs of ${s.station_id}`));
  }

  function renderStations(stations) {
    state.stations = stations;
    if (!changed('stations', stations)) return;
    const box = $('stations');
    if (!stations.length) {
      box.replaceChildren(el('div', { class: 'card empty-state' },
        el('strong', {}, 'No stations registered yet.'),
        el('p', { class: 'muted' }, 'Start a station (Engine + Monitor) with its command, then register it from the Monitor page.')));
      return;
    }
    box.replaceChildren(...stations.map(stationCard));
  }

  function renderIrrigations(data) {
    if (!changed('irrigations', [data, $('history-station').value, $('history-status').value])) return;
    const live = data.live || [];
    $('count-live').textContent = live.length;
    fillRows($('irrigations-live'), live.map((r) => el('tr', {},
      el('td', { class: 'mono' }, r.station_id),
      el('td', { class: 'mono' }, requester(r.operator_id)),
      el('td', {}, statusChip(r.status)),
      el('td', {}, mode(r)),
      el('td', {}, typeof r.elapsed_seconds === 'number' ? `${Math.round(r.elapsed_seconds)} s` : '–'),
      el('td', {}, `${num(r.volume_liters, 2)} L`),
      el('td', {}, `${num(r.flow_rate_lpm)} L/min`),
      el('td', {}, state.signedIn ? el('button', { type: 'button', class: 'btn sm', onclick: () =>
        act(`Irrigation stopped on ${r.station_id}`, 'DELETE', `/api/v1/stations/${r.station_id}/irrigation`) }, 'Stop') : null))),
    8, 'No irrigation in progress.');
    const station = $('history-station').value;
    const status = $('history-status').value;
    const recent = (data.recent || []).filter((r) => (!station || r.station_id === station) && (!status || r.status === status));
    fillRows($('irrigations-history'), recent.map((r) => el('tr', {},
      el('td', { title: r.requested_at }, when(r.requested_at)),
      el('td', { class: 'mono' }, r.station_id),
      el('td', { class: 'mono' }, requester(r.operator_id)),
      el('td', {}, statusChip(r.status)),
      el('td', { class: 'small' }, reasonText(r.deny_reason || r.end_reason) || '–'),
      el('td', {}, mode(r)),
      el('td', {}, typeof r.elapsed_seconds === 'number' ? `${Math.round(r.elapsed_seconds)} s` : '–'),
      el('td', {}, typeof r.volume_liters === 'number' ? `${num(r.volume_liters, 2)} L` : '–'))),
    8, 'No finished irrigations match.');
  }

  function renderOperators(operators) {
    if (!changed('operators', operators)) return;
    const field = operators.filter((o) => o.kind === 'field');
    const seen = field.filter((o) => o.seen);
    fillRows($('operators'), seen.map((o) => {
      const last = o.last_request;
      return el('tr', {},
        el('td', {}, el('span', { class: 'mono' }, o.operator_id), o.name ? el('span', { class: 'faint' }, ` ${o.name}`) : null),
        el('td', {}, !o.active ? chip('disabled', 'bad') : o.online ? chip('online', 'ok') : chip('offline', 'off')),
        el('td', { title: o.last_seen_at || null }, when(o.last_seen_at)),
        el('td', { class: 'mono' }, o.live_irrigations.length ? o.live_irrigations.join(', ') : '–'),
        el('td', {}, last ? el('span', {}, el('span', { class: 'mono' }, last.station_id), ' ', statusChip(last.status),
          last.deny_reason ? el('span', { class: 'faint small' }, ` ${reasonText(last.deny_reason)}`) : null) : '–'));
    }), 5, 'No Field Operator has connected yet.');
  }

  function logItem(e) {
    const details = Object.entries(e.details || {}).filter(([, v]) => v !== null && typeof v !== 'object');
    const open = state.openLogs.has(e.audit_id);
    return el('li', { class: `log o-${e.outcome}` },
      el('details', { open, ontoggle: (event) => {
        if (event.currentTarget.open) state.openLogs.add(e.audit_id);
        else state.openLogs.delete(e.audit_id);
      } },
        el('summary', {},
          el('span', { class: 'when', title: e.ts }, clock(e.ts)),
          chip(e.outcome.toLowerCase(), OUTCOME_CLS[e.outcome] || ''),
          e.ws_id ? el('span', { class: 'mono ws' }, e.ws_id) : null,
          e.source_ip ? el('span', { class: 'mono faint small', title: 'from where' }, e.source_ip) : null,
          el('span', { class: 'msg' }, e.message || e.action),
          el('span', { class: 'faint small cat' }, e.category)),
        el('dl', { class: 'facts small' },
          [['Action', e.action], ['Category', e.category], ['By', `${e.actor_type}${e.actor_id ? ` ${e.actor_id}` : ''}`],
            ...(e.source_ip ? [['From (IP)', e.source_ip]] : []),
            ['Entry', `#${e.audit_id}`]].concat(details).flatMap(([k, v]) => [el('dt', {}, k), el('dd', {}, String(v))]))));
  }
  function renderLogList(list, entries, emptyText) {
    if (!changed(list.id, entries)) return;
    list.replaceChildren(...(entries.length ? entries.map(logItem) : [el('li', { class: 'empty' }, emptyText)]));
  }

  function renderWeather(result) {
    const box = $('weather');
    if (!result.ok) {
      box.replaceChildren(el('p', { class: 'muted' }, 'WM_W (the weather office) is not connected yet.'),
        el('p', { class: 'faint small' }, 'Weather readings and WM_W alerts appear here once the weather office reports to API_Central.'));
      return;
    }
    if (!changed('weather', result.body)) return;
    const alerts = result.body?.alerts || [];
    const readings = result.body?.readings || [];
    const held = result.body?.held_stations || [];
    const office = result.body?.office || null;
    const officeLine = !office
      ? el('div', { class: 'warn-line' }, 'WM_W (the weather office) has not reported yet.')
      : !office.connected
        ? el('div', { class: 'alert-line' }, `WM_W (the weather office) is not reporting (last seen ${when(office.last_seen)}). Active alerts stay in force.`)
        : office.openweather === 'down'
          ? el('div', { class: 'alert-line' }, office.message || 'Unable to access the weather. Connection to OpenWeather not available.')
          : null;
    const prevOffice = state.weatherOffice;
    state.weatherOffice = office ? `${office.connected}|${office.openweather}` : 'none';
    if (prevOffice && prevOffice !== state.weatherOffice && office && office.connected && office.openweather === 'ok'
        && (prevOffice.endsWith('|down') || prevOffice.startsWith('false'))) {
      toast('Connection to OpenWeather restored.', 'ok');
    }
    const intro = el('p', {}, alerts.length ? chip(`${alerts.length} active alert(s)`, 'bad') : chip('no active alerts', 'ok'),
      ' ', held.length ? chip(`${held.length} station(s) held: ${held.join(', ')}`, 'warn') : null,
      ' ', office ? chip(office.connected ? `OpenWeather: ${office.openweather}` : 'WM_W: not reporting',
        office.connected && office.openweather === 'ok' ? 'ok' : 'bad') : null);
    const alertTable = alerts.length ? el('div', { class: 'table-wrap' }, el('table', {},
      el('thead', {}, el('tr', {}, ...['Location', 'Reason', 'Temp °C', 'Conditions', 'Raised', 'Stations held'].map((h) => el('th', {}, h)))),
      el('tbody', {}, ...alerts.map((a) => el('tr', {},
        el('td', { class: 'mono' }, a.location),
        el('td', { class: 'bad-text' }, a.reason || 'alert'),
        el('td', {}, num(a.temperature_c)),
        el('td', {}, dash(a.conditions)),
        el('td', { title: a.raised_at }, when(a.raised_at)),
        el('td', { class: 'mono' }, a.stations?.length ? a.stations.join(', ') : 'no station there')))))) : null;
    const readingTable = el('div', { class: 'table-wrap' }, el('table', {},
      el('thead', {}, el('tr', {}, ...['City', 'Temp °C', 'Conditions', 'Weather', 'Updated'].map((h) => el('th', {}, h)))),
      el('tbody', {}, ...(readings.length ? readings.map((r) => el('tr', {},
        el('td', { class: 'mono' }, r.location),
        el('td', {}, num(r.temperature_c)),
        el('td', {}, dash(r.conditions)),
        el('td', {}, r.bad ? chip(`alert: ${r.reason || 'bad weather'}`, 'bad') : chip('OK', 'ok')),
        el('td', { title: r.observed_at || r.updated_at }, when(r.observed_at || r.updated_at),
          r.stale ? el('span', {}, ' ', chip('stale', 'warn')) : null)))
        : [el('tr', {}, el('td', { colspan: '5', class: 'empty' }, 'No reading yet: WM_W sends one per city every 4 s.'))]))));
    box.replaceChildren(...[officeLine, intro,
      alerts.length ? el('h4', {}, 'Active WM_W alerts') : null, alertTable,
      el('h4', {}, 'Latest readings (OpenWeather, via WM_W)'), readingTable].filter(Boolean));
  }

  function route() {
    const [name, query] = location.hash.replace(/^#/, '').split('?');
    return { view: VIEWS.includes(name) ? name : 'overview', params: new URLSearchParams(query || '') };
  }
  function logFilters() {
    const outcome = $('f-outcome').value;
    const params = new URLSearchParams();
    if ($('f-station').value) params.set('ws_id', $('f-station').value);
    if ($('f-category').value) params.set('category', $('f-category').value);
    if (outcome === 'problems') params.set('problems', '1');
    else if (outcome) params.set('outcome', outcome);
    if ($('f-actor').value) params.set('actor', $('f-actor').value);
    if ($('f-action').value) params.set('action', $('f-action').value);
    if ($('f-from').value) params.set('from', localToUtc($('f-from').value, false));
    if ($('f-to').value) params.set('to', localToUtc($('f-to').value, true));
    if ($('f-text').value.trim()) params.set('q', $('f-text').value.trim());
    return params;
  }
  function localToUtc(value, endOfMinute) {
    const moment = new Date(value);
    if (Number.isNaN(moment.getTime())) return '';
    return new Date(moment.getTime() + (endOfMinute ? 59999 : 0)).toISOString();
  }
  function utcToLocal(value) {
    const moment = new Date(value || '');
    if (!value || Number.isNaN(moment.getTime())) return '';
    const pad = (n) => String(n).padStart(2, '0');
    return `${moment.getFullYear()}-${pad(moment.getMonth() + 1)}-${pad(moment.getDate())}T${pad(moment.getHours())}:${pad(moment.getMinutes())}`;
  }
  function eventsQuery(params, extra = {}) {
    const q = new URLSearchParams(params);
    if (q.get('problems')) q.delete('problems');
    else if (!q.get('outcome')) q.set('all', '1');
    q.set('limit', String(LOG_PAGE));
    for (const [k, v] of Object.entries(extra)) q.set(k, v);
    return `events?${q}`;
  }
  function applyFiltersFromHash(params) {
    const ensure = (select, value) => {
      if (value && ![...select.options].some((o) => o.value === value)) select.append(el('option', { value }, value));
      select.value = value || '';
    };
    ensure($('f-station'), params.get('ws_id'));
    ensure($('f-category'), params.get('category'));
    $('f-outcome').value = params.get('problems') ? 'problems' : (params.get('outcome') || '');
    ensure($('f-actor'), params.get('actor'));
    ensure($('f-action'), params.get('action'));
    $('f-from').value = utcToLocal(params.get('from'));
    $('f-to').value = utcToLocal(params.get('to'));
    $('f-text').value = params.get('q') || '';
  }
  function onFilterChange() {
    const params = logFilters();
    history.replaceState(null, '', `#logs${params.toString() ? `?${params}` : ''}`);
    state.logs = { entries: [], older: false, key: '' };
    refresh();
  }
  for (const id of ['f-station', 'f-category', 'f-outcome', 'f-actor', 'f-action', 'f-from', 'f-to']) {
    $(id).addEventListener('change', onFilterChange);
  }
  let typing = null;
  $('f-text').addEventListener('input', () => {
    clearTimeout(typing);
    typing = setTimeout(onFilterChange, 350);
  });
  $('f-clear').addEventListener('click', () => {
    for (const id of ['f-station', 'f-category', 'f-outcome', 'f-actor', 'f-action', 'f-from', 'f-to']) $(id).value = '';
    $('f-text').value = '';
    onFilterChange();
  });
  $('history-station').addEventListener('change', () => refresh());
  $('history-status').addEventListener('change', () => refresh());

  async function refreshLogs() {
    const params = logFilters();
    const key = params.toString();
    if (state.logs.key !== key) state.logs = { entries: [], older: false, key };
    const res = await api(eventsQuery(params));
    if (!res.ok) return res;
    const newest = res.body.entries || [];
    const ids = new Set(newest.map((e) => e.audit_id));
    const kept = state.logs.older ? state.logs.entries.filter((e) => !ids.has(e.audit_id) && e.audit_id < (newest.at(-1)?.audit_id ?? Infinity)) : [];
    state.logs.entries = newest.concat(kept);
    if (!state.logs.older) state.logs.more = newest.length >= LOG_PAGE;
    renderLogList($('logs'), state.logs.entries, key ? 'No log entries match these filters.' : 'No log entries yet.');
    $('load-older').hidden = !state.logs.more;
    $('log-summary').textContent = `${state.logs.entries.length} entr${state.logs.entries.length === 1 ? 'y' : 'ies'} shown, newest first`;
    return res;
  }
  $('load-older').addEventListener('click', async () => {
    const oldest = state.logs.entries.at(-1)?.audit_id;
    if (!oldest) return;
    const res = await api(eventsQuery(logFilters(), { before: String(oldest) }));
    if (!res.ok) return;
    const older = res.body.entries || [];
    state.logs.entries = state.logs.entries.concat(older);
    state.logs.older = true;
    state.logs.more = older.length >= LOG_PAGE;
    renderLogList($('logs'), state.logs.entries, 'No log entries match these filters.');
    $('load-older').hidden = !state.logs.more;
  });
  $('verify').addEventListener('click', async () => {
    const res = await api('events/verify');
    const out = $('integrity');
    if (!res.ok) out.textContent = 'Could not verify (Central unreachable).';
    else if (res.body.ok) out.textContent = `Hash chain intact: ${res.body.entries} entries verified.`;
    else out.textContent = `TAMPERED: the chain breaks at entry #${res.body.first_bad_id}.`;
    out.className = `small ${res.ok && res.body.ok ? 'ok-text' : 'bad-text'}`;
  });

  async function exportLogs(format) {
    const q = new URLSearchParams(logFilters());
    if (q.get('problems')) q.delete('problems');
    else if (!q.get('outcome')) q.set('all', '1');
    q.set('format', format);
    const out = $('integrity');
    out.className = 'small faint';
    out.textContent = `Preparing ${format.toUpperCase()} export…`;
    let response;
    try {
      response = await fetch(`/api/v1/events/export?${q}`, { cache: 'no-store', credentials: 'same-origin' });
    } catch {
      response = null;
    }
    if (!response || !response.ok) {
      let detail = 'Central unreachable';
      try { detail = (await response.json()).error || detail; } catch { }
      out.className = 'small bad-text';
      out.textContent = `Export failed: ${detail}.`;
      return;
    }
    const disposition = response.headers.get('Content-Disposition') || '';
    const name = (disposition.match(/filename="([^"]+)"/) || [])[1] || `audit.${format}`;
    const url = URL.createObjectURL(await response.blob());
    const link = el('a', { href: url, download: name });
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 10000);
    const truncated = response.headers.get('X-WM-Truncated') === '1';
    out.className = `small ${truncated ? 'bad-text' : 'ok-text'}`;
    out.textContent = truncated
      ? `Downloaded ${name}: only the first 5000 matching entries; narrow the dates to get the rest.`
      : `Downloaded ${name}.`;
  }
  $('export-csv').addEventListener('click', () => exportLogs('csv'));
  $('export-json').addEventListener('click', () => exportLogs('json'));

  function showView(view) {
    for (const section of document.querySelectorAll('[data-view]')) section.hidden = section.dataset.view !== view;
    for (const link of document.querySelectorAll('[data-nav]')) link.classList.toggle('active', link.dataset.nav === view);
  }
  window.addEventListener('hashchange', () => {
    const { view, params } = route();
    if (view === 'logs') applyFiltersFromHash(params);
    showView(view);
    refresh();
  });

  let wasDown = false;
  function setLive(ok, message) {
    if (ok && wasDown) toast('API_Central reachable again', 'ok', 'Live data restored.');
    wasDown = !ok;
    $('live').className = `live ${ok ? 'on' : 'down'}`;
    $('live').textContent = ok ? 'Live' : 'Offline';
    $('banner').hidden = ok;
    $('banner').textContent = ok ? '' : message;
  }

  async function refreshMeta() {
    if (Date.now() - state.metaAt < META_MS && state.meta) return;
    const res = await api('meta');
    if (!res.ok) return;
    state.meta = res.body;
    state.metaAt = Date.now();
    setOptions($('f-station'), res.body.stations || [], 'All stations');
    setOptions($('f-category'), res.body.categories || [], 'All categories');
    setOptions($('f-actor'), res.body.operators || [], 'Anyone');
    setOptions($('f-action'), res.body.actions || [], 'All events');
    setOptions($('history-station'), res.body.stations || [], 'All');
    const { view, params } = route();
    if (view === 'logs') applyFiltersFromHash(params);
  }

  let running = false;
  async function refresh() {
    if (running) return;
    running = true;
    const { view } = route();
    try {
      const calls = [api('summary')];
      if (view === 'overview') calls.push(api('stations'), api('events?limit=8'));
      if (view === 'stations') calls.push(api('stations'), api('security'));
      if (view === 'irrigations') calls.push(api('irrigations?scope=all&limit=100'));
      if (view === 'operators') calls.push(api('operators'));
      if (view === 'weather') calls.push(api('weather'));
      if (view === 'logs') calls.push(refreshLogs());
      const [summary, ...rest] = await Promise.all(calls);
      const failed = [summary, ...rest].find((r) => !r.ok && !(view === 'weather' && r.status === 404));
      if (failed) {
        const reason = failed.body?.error || `HTTP ${failed.status}`;
        setLive(false, {
          api_central_unreachable: 'Unable to connect to WM_Central: API_Central is unreachable. Showing the last data received.',
          api_central_stopped: 'API_Central is stopped (by the Central admin). Irrigation keeps running; showing the last data received.',
        }[reason] || `API_Central refused the request (${reason}).`);
        return;
      }
      if (view === 'overview') {
        renderTiles(summary.body, rest[1].body.entries || []);
        renderOverviewStations(rest[0].body.stations || []);
      } else {
        renderTiles(summary.body);
      }
      if (view === 'stations') { renderStations(rest[0].body.stations || []); renderSecurity(rest[1]); }
      if (view === 'irrigations') renderIrrigations(rest[0].body);
      if (view === 'operators') renderOperators(rest[0].body.operators || []);
      if (view === 'weather') renderWeather(rest[0]);
      $('updated').textContent = `Updated ${new Date().toLocaleTimeString()}`;
      setLive(true);
      refreshMeta();
    } catch {
      setLive(false, 'The dashboard server is unreachable.');
    } finally {
      running = false;
    }
  }

  async function loop() {
    await refresh();
    setTimeout(loop, POLL_MS);
  }

  const first = route();
  if (first.view === 'logs') applyFiltersFromHash(first.params);
  showView(first.view);
  checkSession();
  setInterval(checkSession, 60000);
  loop();
})();
