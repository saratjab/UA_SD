'use strict';
(() => {
  const POLL_MS = 2000;
  const $ = (id) => document.getElementById(id);

  function el(tag, attrs = {}, ...children) {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(attrs)) {
      if (value === null || value === undefined || value === false) continue;
      if (key === 'class') node.className = value;
      else if (key === 'title') node.title = value;
      else node.setAttribute(key, value);
    }
    for (const child of children.flat()) {
      if (child === null || child === undefined) continue;
      node.append(child instanceof Node ? child : document.createTextNode(String(child)));
    }
    return node;
  }

  const chip = (text, cls) => el('span', { class: `chip ${cls || ''}` }, text);
  const statusChip = (status) => chip(status === 'OUT_OF_SERVICE' ? 'Out of service' : status, `s-${status}`);
  const dash = (value) => (value === null || value === undefined || value === '' ? '–' : value);
  const num = (value, digits = 1) => (typeof value === 'number' ? value.toFixed(digits) : '–');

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

  function replaceRows(tbody, rows, columns, emptyText) {
    tbody.replaceChildren();
    if (!rows.length) {
      tbody.append(el('tr', {}, el('td', { colspan: String(columns), class: 'empty' }, emptyText)));
      return;
    }
    for (const row of rows) tbody.append(row);
  }

  async function api(path) {
    const response = await fetch(`/api/v1/${path}`, { headers: { Accept: 'application/json' }, cache: 'no-store' });
    let body = null;
    try { body = await response.json(); } catch { body = null; }
    return { ok: response.ok, status: response.status, body };
  }


  function renderTiles(summary) {
    const overview = summary.overview || {};
    const by = overview.by_status || {};
    const audit = summary.audit || {};
    const tiles = [
      ['Stations', overview.stations ?? 0, ''],
      ['Available', by.AVAILABLE ?? 0, 'ok'],
      ['Watering', by.WATERING ?? 0, 'ok'],
      ['Leak', by.LEAK ?? 0, (by.LEAK ? 'bad' : '')],
      ['Out of service', by.OUT_OF_SERVICE ?? 0, (by.OUT_OF_SERVICE ? 'warn' : '')],
      ['Disconnected', by.DISCONNECTED ?? 0, ''],
      ['Operators active', `${summary.operators?.active ?? 0}/${summary.operators?.field ?? 0}`, ''],
      ['Failures · alerts', `${audit.FAILURE ?? 0} · ${audit.ALERT ?? 0}`, (audit.ALERT ? 'bad' : '')],
    ];
    $('tiles').replaceChildren(...tiles.map(([label, value, cls]) =>
      el('div', { class: `tile ${cls}` }, el('div', { class: 'label' }, label), el('div', { class: 'value' }, value))));
  }

  function renderStations(stations) {
    $('count-stations').textContent = stations.length;
    replaceRows($('stations'), stations.map((s) => {
      const reg = s.registration || {};
      const key = s.key || {};
      const keyCell = key.state === 'NONE'
        ? chip('no key yet', 's-DISCONNECTED')
        : el('span', {}, chip(`v${key.key_version} ${key.state === 'ACTIVE' ? 'active' : 'revoked'}`,
          key.state === 'ACTIVE' ? 'ok' : 'bad'));
      const irrigation = s.irrigation
        ? `${s.irrigation.operator_id || '?'} · ${num(s.irrigation.volume_liters, 2)} L`
        : '–';
      return el('tr', { class: `status-${s.status}` },
        el('td', { class: 'mono' }, s.station_id),
        el('td', {}, dash(s.location)),
        el('td', {}, statusChip(s.status)),
        el('td', { title: reg.registered_at ? `since ${reg.registered_at}` : null },
          reg.registered ? chip('registered', 'ok') : chip('not registered', 'bad')),
        el('td', {}, s.activation === 'BLOCKED' ? chip('blocked', 'warn') : chip('active', 'ok')),
        el('td', { title: key.issued_at ? `issued ${key.issued_at}` : null }, keyCell),
        el('td', {}, irrigation),
        el('td', { class: s.fault ? 'bad-text' : 'faint' }, dash(s.fault)));
    }), 8, 'No stations registered yet.');
  }

  function renderIrrigations(live) {
    $('count-irrigations').textContent = live.length;
    replaceRows($('irrigations'), live.map((r) => {
      const mode = r.duration_seconds ? `${r.duration_seconds} s`
        : r.target_volume_liters ? `${r.target_volume_liters} L` : 'manual';
      return el('tr', {},
        el('td', { class: 'mono' }, r.station_id),
        el('td', { class: 'mono' }, dash(r.operator_id)),
        el('td', {}, statusChip(r.status)),
        el('td', {}, mode),
        el('td', {}, typeof r.elapsed_seconds === 'number' ? `${Math.round(r.elapsed_seconds)} s` : '–'),
        el('td', {}, `${num(r.volume_liters, 2)} L`),
        el('td', {}, `${num(r.flow_rate_lpm)} L/min`));
    }), 7, 'No irrigation in progress.');
  }

  function renderOperators(operators) {
    const field = operators.filter((o) => o.kind === 'field');
    $('count-operators').textContent = field.length;
    replaceRows($('operators'), operators.map((o) => {
      const last = o.last_request;
      return el('tr', { class: o.kind === 'system' ? 'system' : null },
        el('td', {}, el('span', { class: 'mono' }, o.operator_id), o.name ? el('span', { class: 'faint' }, ` ${o.name}`) : null),
        el('td', {}, o.active ? chip('enabled', 'ok') : chip('disabled', 'bad')),
        el('td', { title: o.last_seen_at || null }, o.kind === 'system' ? '–' : when(o.last_seen_at)),
        el('td', { class: 'mono' }, o.live_irrigations.length ? o.live_irrigations.join(', ') : '–'),
        el('td', {}, last ? el('span', {}, `${last.station_id} `, statusChip(last.status),
          last.deny_reason ? el('span', { class: 'faint' }, ` ${last.deny_reason}`) : null) : '–'));
    }), 5, 'No operators.');
  }

  function describeDetails(details) {
    return Object.entries(details || {})
      .filter(([, value]) => value !== null && typeof value !== 'object')
      .map(([key, value]) => `${key}=${value}`)
      .join(' · ');
  }

  function renderEvents(entries) {
    $('count-events').textContent = entries.length;
    const list = $('events');
    list.replaceChildren();
    if (!entries.length) {
      list.append(el('li', { class: 'empty' }, 'No errors or alerts recorded.'));
      return;
    }
    for (const e of entries) {
      list.append(el('li', { class: `feed-item o-${e.outcome}` },
        el('div', { class: 'row' },
          chip(e.outcome, e.outcome === 'ALERT' ? 'bad' : 'warn'),
          el('strong', {}, e.action),
          e.ws_id ? el('span', { class: 'mono' }, e.ws_id) : null,
          el('span', { class: 'grow' }),
          el('span', { class: 'faint', title: e.ts }, when(e.ts))),
        el('div', { class: 'faint small' },
          `${e.category} · by ${e.actor_type}${e.actor_id ? ` ${e.actor_id}` : ''}`,
          describeDetails(e.details) ? ` · ${describeDetails(e.details)}` : '')));
    }
  }

  function renderWeather(result) {
    const box = $('weather');
    box.replaceChildren();
    if (!result.ok) {
      box.append(el('p', { class: 'muted' }, 'WM_W (weather office) is not connected yet.'),
        el('p', { class: 'faint small' }, 'Weather readings and WM_W alerts appear here once the weather office reports to API_Central.'));
      return;
    }
    const data = result.body || {};
    const alerts = data.alerts || [];
    const readings = data.readings || [];
    box.append(el('p', {}, alerts.length ? chip(`${alerts.length} active alert(s)`, 'bad') : chip('no active alerts', 'ok')));
    for (const a of alerts) {
      box.append(el('p', { class: 'bad-text' }, `${a.location}: ${a.reason || 'alert'} (${when(a.raised_at)})`));
    }
    for (const r of readings) {
      box.append(el('p', {}, `${r.location}: ${num(r.temperature_c)} °C ${r.conditions || ''}`));
    }
  }

  function setLive(ok, message) {
    const live = $('live');
    live.className = `live ${ok ? 'on' : 'down'}`;
    live.textContent = ok ? 'Live' : 'Offline';
    const banner = $('banner');
    banner.hidden = ok;
    banner.textContent = ok ? '' : message;
  }

  async function refresh() {
    try {
      const [summary, stations, operators, irrigations, events, weather] = await Promise.all([
        api('summary'), api('stations'), api('operators'), api('irrigations?scope=live'),
        api('events?limit=40'), api('weather'),
      ]);
      const failed = [summary, stations, operators, irrigations, events].find((r) => !r.ok);
      if (failed) {
        const reason = failed.body?.error || `HTTP ${failed.status}`;
        setLive(false, reason === 'api_central_unreachable'
          ? 'WM_Central (API_Central) is unreachable. Showing the last data received.'
          : `API_Central refused the request (${reason}).`);
        return;
      }
      renderTiles(summary.body);
      renderStations(stations.body.stations || []);
      renderOperators(operators.body.operators || []);
      renderIrrigations(irrigations.body.live || []);
      renderEvents(events.body.entries || []);
      renderWeather(weather);
      $('updated').textContent = `Updated ${new Date().toLocaleTimeString()}`;
      setLive(true);
    } catch (err) {
      setLive(false, 'The dashboard server is unreachable.');
    }
  }

  async function loop() {
    await refresh();
    setTimeout(loop, POLL_MS);
  }
  loop();
})();
