'use strict';
const assert = require('node:assert/strict');
const http = require('node:http');
const { after, before, test } = require('node:test');

const { createFrontServer, loadConfig } = require('../server.js');

const quiet = { warn() {}, log() {} };
let upstream;
let upstreamRequests = [];
let front;
let frontUrl;

function listen(server) {
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server.address().port)));
}

const ADMIN = 'admin-secret';

function get(url, options = {}) {
  const { body, ...rest } = options;
  return new Promise((resolve, reject) => {
    const req = http.request(url, { method: 'GET', ...rest }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString() }));
    });
    req.on('error', reject);
    req.end(body);
  });
}

const FRONT = { 'X-WM-Front': '1', 'Content-Type': 'application/json' };

async function signIn(token = ADMIN, headers = {}) {
  const res = await get(`${frontUrl}/session`, { method: 'POST', headers: { ...FRONT, ...headers }, body: JSON.stringify({ token }) });
  const cookie = String(res.headers['set-cookie'] || '').split(';')[0];
  return { res, cookie };
}

before(async () => {
  upstream = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      upstreamRequests.push({ method: req.method, url: req.url, headers: req.headers, body: Buffer.concat(chunks).toString() });
      const auth = req.headers.authorization;
      let status = req.url.startsWith('/api/v1/stations/WS_404') ? 404 : 200;
      let payload = { path: req.url };
      if (req.url === '/api/v1/whoami') {
        if (auth === `Bearer ${ADMIN}`) payload = { scope: 'admin' };
        else if (auth === 'Bearer read-secret') payload = { scope: 'read' };
        else status = 401;
      }
      if (req.url.startsWith('/api/v1/events/export') || req.url.startsWith('/api/v1/stations/CSV')) {
        const csv = 'audit_id,ts,action\n1,2026-12-13T10:00:00.000Z,AUTH_FAILED\n';
        const disposition = req.url.includes('evil') ? 'attachment; filename="../../etc/passwd"'
          : 'attachment; filename="audit_20261213T100000Z.csv"';
        res.writeHead(200, { 'Content-Type': 'text/csv; charset=utf-8', 'Content-Disposition': disposition,
          'X-WM-Truncated': '1', 'Content-Length': Buffer.byteLength(csv) });
        res.end(csv);
        return;
      }
      const body = JSON.stringify(payload);
      res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(body) });
      res.end(body);
    });
  });
  const upstreamPort = await listen(upstream);
  front = createFrontServer({ apiUrl: `http://127.0.0.1:${upstreamPort}`, readToken: 'read-secret', timeoutMs: 2000 }, quiet);
  frontUrl = `http://127.0.0.1:${await listen(front)}`;
});

after(() => {
  front.close();
  upstream.close();
});

test('serves the dashboard with security headers', async () => {
  const res = await get(`${frontUrl}/`);
  assert.equal(res.status, 200);
  assert.match(res.headers['content-type'], /text\/html/);
  assert.match(res.headers['content-security-policy'], /default-src 'self'/);
  assert.equal(res.headers['x-content-type-options'], 'nosniff');
  assert.doesNotMatch(res.body, /read-secret/);
  assert.equal((await get(`${frontUrl}/app.js`)).status, 200);
  assert.equal((await get(`${frontUrl}/../server.js`)).status, 404);
  assert.equal((await get(`${frontUrl}/server.js`)).status, 404);
});

test('forwards allowed GETs with the read token and drops client credentials', async () => {
  upstreamRequests = [];
  const res = await get(`${frontUrl}/api/v1/stations?x=1`, {
    headers: { Authorization: 'Bearer stolen-admin-token', Cookie: 'session=1' },
  });
  assert.equal(res.status, 200);
  assert.deepEqual(JSON.parse(res.body), { path: '/api/v1/stations?x=1' });
  assert.equal(upstreamRequests.length, 1);
  assert.equal(upstreamRequests[0].headers.authorization, 'Bearer read-secret');
  assert.equal(upstreamRequests[0].headers.cookie, undefined);
});

test('passes upstream status codes through', async () => {
  const res = await get(`${frontUrl}/api/v1/stations/WS_404`);
  assert.equal(res.status, 404);
});

test('refuses paths off the allowlist and writes that are not admin actions', async () => {
  upstreamRequests = [];
  for (const path of ['/api/v1/audit', '/api/v1/stations/WS_001/key', '/v1/control', '/api/v1/stations/a%2Fb',
    '/api/v1/whoami']) {
    assert.equal((await get(`${frontUrl}${path}`)).status, 404, path);
  }
  for (const [method, path] of [['POST', '/api/v1/stations/WS_001/activation'], ['DELETE', '/api/v1/stations'],
    ['PUT', '/api/v1/stations/WS_001/key'], ['POST', '/api/v1/events']]) {
    assert.equal((await get(`${frontUrl}${path}`, { method, headers: FRONT })).status, 405, `${method} ${path}`);
  }
  assert.equal(upstreamRequests.length, 0);
});

test('signs in only with the admin token and keeps it server-side', async () => {
  assert.equal((await signIn('read-secret')).res.status, 401);
  assert.equal(JSON.parse((await signIn('nope')).res.body).error, 'wrong_token');
  const { res, cookie } = await signIn();
  assert.equal(res.status, 200);
  assert.match(res.headers['set-cookie'][0], /HttpOnly; SameSite=Strict/);
  assert.doesNotMatch(res.headers['set-cookie'][0], /Secure/);
  assert.doesNotMatch(res.body + cookie, /admin-secret/);
  assert.deepEqual(JSON.parse((await get(`${frontUrl}/session`, { headers: { Cookie: cookie } })).body), { signedIn: true });
  assert.deepEqual(JSON.parse((await get(`${frontUrl}/session`)).body), { signedIn: false });
  const https = await signIn(ADMIN, { 'X-Forwarded-Proto': 'https' });
  assert.match(https.res.headers['set-cookie'][0], /; Secure/);
  const out = await get(`${frontUrl}/session`, { method: 'DELETE', headers: { ...FRONT, Cookie: cookie } });
  assert.match(out.headers['set-cookie'][0], /Max-Age=0/);
  assert.deepEqual(JSON.parse((await get(`${frontUrl}/session`, { headers: { Cookie: cookie } })).body), { signedIn: false });
});

test('sign-in needs the page header and is rate limited per address', async () => {
  const noHeader = await get(`${frontUrl}/session`, { method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ token: ADMIN }) });
  assert.equal(noHeader.status, 403);
  const ip = { 'X-Forwarded-For': '203.0.113.7' };
  for (let i = 0; i < 5; i += 1) assert.equal((await signIn('bad', ip)).res.status, 401);
  assert.equal((await signIn(ADMIN, ip)).res.status, 429);
});

test('writes need a session and the page header, then use the admin token', async () => {
  upstreamRequests = [];
  const path = `${frontUrl}/api/v1/stations/WS_001/irrigation`;
  const body = JSON.stringify({ duration_seconds: 30 });
  assert.equal((await get(path, { method: 'POST', headers: FRONT, body })).status, 401);
  const { cookie } = await signIn();
  upstreamRequests = [];
  assert.equal((await get(path, { method: 'POST', headers: { 'Content-Type': 'application/json', Cookie: cookie }, body })).status, 403);
  assert.equal((await get(path, { method: 'POST', headers: { ...FRONT, Cookie: cookie, Origin: 'http://evil.example' }, body })).status, 403);
  assert.equal(upstreamRequests.length, 0);
  const res = await get(path, { method: 'POST', headers: { ...FRONT, Cookie: cookie, Authorization: 'Bearer x' }, body });
  assert.equal(res.status, 200);
  const [sent] = upstreamRequests;
  assert.equal(sent.method, 'POST');
  assert.equal(sent.url, '/api/v1/stations/WS_001/irrigation');
  assert.equal(sent.headers.authorization, `Bearer ${ADMIN}`);
  assert.match(sent.headers['idempotency-key'], /^[0-9a-f-]{36}$/);
  assert.equal(sent.headers.cookie, undefined);
  assert.deepEqual(JSON.parse(sent.body), { duration_seconds: 30 });
  for (const [method, p, b] of [['DELETE', '/api/v1/stations/WS_001/irrigation'], ['DELETE', '/api/v1/stations/WS_001/key'],
    ['PUT', '/api/v1/stations/WS_001/activation', '{"state":"BLOCKED"}']]) {
    assert.equal((await get(`${frontUrl}${p}`, { method, headers: { ...FRONT, Cookie: cookie }, body: b })).status, 200, p);
  }
  upstreamRequests = [];
  await get(`${frontUrl}/api/v1/stations`, { headers: { Cookie: cookie } });
  assert.equal(upstreamRequests[0].headers.authorization, 'Bearer read-secret');
  upstreamRequests = [];
  await get(`${frontUrl}/api/v1/events?all=1&ws_id=WS_001`, { headers: { Cookie: cookie } });
  assert.equal(upstreamRequests[0].headers.authorization, `Bearer ${ADMIN}`);
  upstreamRequests = [];
  await get(`${frontUrl}/api/v1/events?all=1&ws_id=WS_001`);
  assert.equal(upstreamRequests[0].headers.authorization, 'Bearer read-secret');
});

test('"all stations" actions need a session and are forwarded with the admin token', async () => {
  const routes = [['POST', '/api/v1/stations/all/irrigation', '{"duration_seconds":60}'],
    ['DELETE', '/api/v1/stations/all/irrigation'],
    ['PUT', '/api/v1/stations/all/activation', '{"state":"BLOCKED"}'],
    ['DELETE', '/api/v1/stations/all/key']];
  upstreamRequests = [];
  for (const [method, p, b] of routes) {
    assert.equal((await get(`${frontUrl}${p}`, { method, headers: FRONT, body: b })).status, 401, p);
  }
  assert.equal(upstreamRequests.length, 0);
  const { cookie } = await signIn();
  upstreamRequests = [];
  for (const [method, p, b] of routes) {
    assert.equal((await get(`${frontUrl}${p}`, { method, headers: { ...FRONT, Cookie: cookie }, body: b })).status, 200, p);
  }
  assert.deepEqual(upstreamRequests.map((r) => `${r.method} ${r.url}`), routes.map(([m, p]) => `${m} ${p}`));
  assert.ok(upstreamRequests.every((r) => r.headers.authorization === `Bearer ${ADMIN}`));
});

test('the allowlist covers the dashboard reads', async () => {
  for (const path of ['/api/v1/meta', '/api/v1/events/verify', '/api/v1/irrigations', '/api/v1/weather']) {
    assert.equal((await get(`${frontUrl}${path}`)).status, 200, path);
  }
});

test('reports 502 when API_Central is down', async () => {
  const dead = createFrontServer({ apiUrl: 'http://127.0.0.1:9', readToken: 't', timeoutMs: 1000 }, quiet);
  const url = `http://127.0.0.1:${await listen(dead)}`;
  try {
    const res = await get(`${url}/api/v1/summary`);
    assert.equal(res.status, 502);
    assert.equal(JSON.parse(res.body).error, 'api_central_unreachable');
  } finally {
    dead.close();
  }
});

test('configuration is validated', () => {
  assert.throws(() => loadConfig({ API_READ_TOKEN: 't' }), /API_CENTRAL_URL/);
  assert.throws(() => loadConfig({ API_CENTRAL_URL: 'http://c:8080' }), /API_READ_TOKEN/);
  assert.throws(() => loadConfig({ API_CENTRAL_URL: 'http://c:8080/path', API_READ_TOKEN: 't' }), /origin/);
  const config = loadConfig({ API_CENTRAL_URL: 'https://central.example.com/', API_READ_TOKEN: 't', PORT: '9000' });
  assert.equal(config.apiUrl, 'https://central.example.com');
  assert.equal(config.port, 9000);
});

test('audit export passes CSV through with a safe download name', async () => {
  upstreamRequests = [];
  const res = await get(`${frontUrl}/api/v1/events/export?format=csv&action=AUTH_FAILED&from=2026-12-13`);
  assert.equal(res.status, 200);
  assert.match(res.headers['content-type'], /^text\/csv/);
  assert.equal(res.headers['content-disposition'], 'attachment; filename="audit_20261213T100000Z.csv"');
  assert.equal(res.headers['x-wm-truncated'], '1');
  assert.match(res.body, /AUTH_FAILED/);
  assert.equal(upstreamRequests[0].headers.authorization, 'Bearer read-secret');
  assert.equal(upstreamRequests[0].url, '/api/v1/events/export?format=csv&action=AUTH_FAILED&from=2026-12-13');

  const evil = await get(`${frontUrl}/api/v1/events/export?format=csv&q=evil`);
  assert.equal(evil.status, 200);
  assert.equal(evil.headers['content-disposition'], undefined, 'an unexpected file name is not passed on');

  const { cookie } = await signIn();
  upstreamRequests = [];
  await get(`${frontUrl}/api/v1/events/export?format=json`, { headers: { Cookie: cookie } });
  assert.equal(upstreamRequests[0].headers.authorization, `Bearer ${ADMIN}`, 'an admin session exports with IPs');
});

test('other routes still refuse a non-JSON answer from Central', async () => {
  const res = await get(`${frontUrl}/api/v1/stations/CSV_1`);
  assert.equal(res.status, 502);
  assert.equal(res.headers['content-disposition'], undefined);
});
