'use strict';

const fs = require('node:fs');
const http = require('node:http');
const https = require('node:https');
const path = require('node:path');

const PUBLIC_DIR = path.join(__dirname, 'public');
const STATIC_FILES = {
  '/': ['index.html', 'text/html; charset=utf-8'],
  '/index.html': ['index.html', 'text/html; charset=utf-8'],
  '/app.js': ['app.js', 'text/javascript; charset=utf-8'],
  '/style.css': ['style.css', 'text/css; charset=utf-8'],
};
// The only API_Central paths the Front forwards (all read-only).
const API_PATH = /^\/api\/v1\/(health|summary|stations|stations\/[A-Za-z0-9_-]{1,64}|operators|irrigations|events|weather)$/;
const MAX_QUERY = 512;
const MAX_UPSTREAM_BYTES = 2 * 1024 * 1024;

const SECURITY_HEADERS = {
  'Content-Security-Policy': "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; " +
    "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
  'X-Content-Type-Options': 'nosniff',
  'X-Frame-Options': 'DENY',
  'Referrer-Policy': 'no-referrer',
  'Cache-Control': 'no-store',
};

function loadConfig(env = process.env) {
  const config = {
    port: Number.parseInt(env.PORT || '8088', 10),
    host: env.HOST || '0.0.0.0',
    apiUrl: (env.API_CENTRAL_URL || '').replace(/\/+$/, ''),
    readToken: env.API_READ_TOKEN || '',
    caFile: env.API_CENTRAL_CA_FILE || '',
    timeoutMs: Number.parseInt(env.API_TIMEOUT_MS || '5000', 10),
  };
  if (!/^https?:\/\/[^/]+$/.test(config.apiUrl)) {
    throw new Error('API_CENTRAL_URL must be an http(s) origin, e.g. https://central.example.com');
  }
  if (!config.readToken) throw new Error('API_READ_TOKEN is required');
  if (!(config.port >= 0 && config.port <= 65535)) throw new Error('PORT must be between 0 and 65535');
  return config;
}

function send(res, status, body, contentType = 'application/json; charset=utf-8', extra = {}) {
  const data = Buffer.isBuffer(body) ? body : Buffer.from(typeof body === 'string' ? body : JSON.stringify(body));
  res.writeHead(status, { ...SECURITY_HEADERS, ...extra, 'Content-Type': contentType, 'Content-Length': data.length });
  res.end(data);
}

function createFrontServer(config, log = console) {
  const upstream = new URL(config.apiUrl);
  const client = upstream.protocol === 'https:' ? https : http;
  const agentOptions = { keepAlive: true };
  if (config.caFile) agentOptions.ca = fs.readFileSync(config.caFile);
  const agent = new client.Agent(agentOptions);
  const files = {};
  for (const [route, [name, type]] of Object.entries(STATIC_FILES)) {
    files[route] = [fs.readFileSync(path.join(PUBLIC_DIR, name)), type];
  }

  function proxy(req, res, pathname, search) {
    const headers = {
      Accept: 'application/json',
      Authorization: `Bearer ${config.readToken}`, // the client's own Authorization/Cookie are never forwarded
    };
    const forwardedFor = req.socket.remoteAddress;
    if (forwardedFor) headers['X-Forwarded-For'] = forwardedFor;
    const request = client.request({
      protocol: upstream.protocol,
      hostname: upstream.hostname,
      port: upstream.port || undefined,
      method: 'GET',
      path: pathname + search,
      headers,
      agent,
      timeout: config.timeoutMs,
    }, (response) => {
      const chunks = [];
      let size = 0;
      response.on('data', (chunk) => {
        size += chunk.length;
        if (size > MAX_UPSTREAM_BYTES) {
          response.destroy();
          return;
        }
        chunks.push(chunk);
      });
      response.on('end', () => {
        if (res.headersSent) return;
        const type = String(response.headers['content-type'] || '');
        if (!type.startsWith('application/json')) {
          send(res, 502, { error: 'api_central_bad_response' });
          return;
        }
        send(res, response.statusCode || 502, Buffer.concat(chunks));
      });
      response.on('error', () => {
        if (!res.headersSent) send(res, 502, { error: 'api_central_unreachable' });
      });
    });
    request.on('timeout', () => request.destroy(new Error('timeout')));
    request.on('error', (err) => {
      log.warn(`API_Central request failed: ${err.message}`);
      if (!res.headersSent) send(res, 502, { error: 'api_central_unreachable' });
    });
    request.end();
  }

  const server = http.createServer((req, res) => {
    let url;
    try {
      url = new URL(req.url, 'http://front.local');
    } catch {
      send(res, 400, { error: 'bad_request' });
      return;
    }
    if (req.method !== 'GET' && req.method !== 'HEAD') {
      send(res, 405, { error: 'method_not_allowed' }, undefined, { Allow: 'GET' });
      return;
    }
    if (url.pathname === '/healthz') {
      send(res, 200, { status: 'ok', service: 'WM_Front' });
      return;
    }
    if (url.pathname.startsWith('/api/')) {
      if (!API_PATH.test(url.pathname) || url.search.length > MAX_QUERY) {
        send(res, 404, { error: 'not_found' });
        return;
      }
      proxy(req, res, url.pathname, url.search);
      return;
    }
    const file = files[url.pathname];
    if (!file) {
      send(res, 404, 'Not found', 'text/plain; charset=utf-8');
      return;
    }
    send(res, 200, file[0], file[1]);
  });
  server.on('close', () => agent.destroy());
  return server;
}

if (require.main === module) {
  let config;
  try {
    config = loadConfig();
  } catch (err) {
    console.error(`WM_Front configuration error: ${err.message}`);
    process.exit(2);
  }
  const server = createFrontServer(config);
  server.listen(config.port, config.host, () => {
    console.log(`WM_Front dashboard on http://${config.host}:${server.address().port} -> API_Central ${config.apiUrl}`);
  });
  const stop = () => server.close(() => process.exit(0));
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
}

module.exports = { createFrontServer, loadConfig, API_PATH };
