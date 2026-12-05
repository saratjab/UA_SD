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

function get(url, options = {}) {
  return new Promise((resolve, reject) => {
    const req = http.request(url, { method: 'GET', ...options }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString() }));
    });
    req.on('error', reject);
    req.end();
  });
}

before(async () => {
  upstream = http.createServer((req, res) => {
    upstreamRequests.push({ method: req.method, url: req.url, headers: req.headers });
    const body = JSON.stringify({ path: req.url });
    res.writeHead(req.url.startsWith('/api/v1/stations/WS_404') ? 404 : 200,
      { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(body) });
    res.end(body);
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

test('refuses paths off the allowlist and non-GET methods', async () => {
  upstreamRequests = [];
  for (const path of ['/api/v1/audit', '/api/v1/stations/WS_001/key', '/v1/control', '/api/v1/stations/a%2Fb']) {
    assert.equal((await get(`${frontUrl}${path}`)).status, 404, path);
  }
  for (const method of ['PUT', 'DELETE', 'POST']) {
    assert.equal((await get(`${frontUrl}/api/v1/stations/WS_001/activation`, { method })).status, 405, method);
  }
  assert.equal(upstreamRequests.length, 0);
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
