'use strict';

const crypto = require('node:crypto');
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
const WS_ID = '[A-Za-z0-9_-]{1,64}';
const API_PATH = new RegExp(`^/api/v1/(health|summary|meta|stations|stations/${WS_ID}|operators|irrigations|events|events/verify|events/export|weather|security)$`);
const EXPORT_PATH = '/api/v1/events/export';
const EXPORT_DISPOSITION = /^attachment; filename="audit_[0-9TZ]{16}\.(csv|json)"$/;
const WRITE_ROUTES = [
  ['POST', new RegExp(`^/api/v1/stations/${WS_ID}/irrigation$`)],
  ['DELETE', new RegExp(`^/api/v1/stations/${WS_ID}/irrigation$`)],
  ['PUT', new RegExp(`^/api/v1/stations/${WS_ID}/activation$`)],
  ['DELETE', new RegExp(`^/api/v1/stations/${WS_ID}/key$`)],
  ['PUT', new RegExp(`^/api/v1/stations/${WS_ID}/key-tamper$`)],
  ['DELETE', new RegExp(`^/api/v1/stations/${WS_ID}/key-tamper$`)],
  ['PUT', /^\/api\/v1\/security\/token-ttl$/],
];
const MAX_QUERY = 512;
const MAX_UPSTREAM_BYTES = 2 * 1024 * 1024;
const MAX_EXPORT_BYTES = 8 * 1024 * 1024;
const MAX_BODY_BYTES = 16 * 1024;
const SESSION_COOKIE = 'wm_session';
const SESSION_TTL_MS = 8 * 60 * 60 * 1000;
const MAX_SESSIONS = 50;
const SIGNIN_MAX_FAILURES = 5;
const SIGNIN_WINDOW_MS = 5 * 60 * 1000;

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

function parseCookies(header) {
  const cookies = {};
  for (const part of String(header || '').split(';')) {
    const index = part.indexOf('=');
    if (index > 0) cookies[part.slice(0, index).trim()] = part.slice(index + 1).trim();
  }
  return cookies;
}

function clientIp(req) {
  const forwarded = String(req.headers['x-forwarded-for'] || '').split(',').map((s) => s.trim()).filter(Boolean);
  return forwarded.length ? forwarded[forwarded.length - 1] : (req.socket.remoteAddress || '');
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(Object.assign(new Error('request body too large'), { status: 413 }));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function parseJson(buffer) {
  if (!buffer.length) return {};
  const value = JSON.parse(buffer.toString('utf-8'));
  if (value === null || typeof value !== 'object' || Array.isArray(value)) throw new Error('not an object');
  return value;
}


class SessionStore {
  constructor(now = Date.now) {
    this.now = now;
    this.sessions = new Map();
    this.failures = new Map();
  }

  create(token) {
    this.prune();
    while (this.sessions.size >= MAX_SESSIONS) this.sessions.delete(this.sessions.keys().next().value);
    const id = crypto.randomBytes(32).toString('base64url');
    this.sessions.set(id, { token, expires: this.now() + SESSION_TTL_MS });
    return id;
  }

  get(id) {
    const session = id ? this.sessions.get(id) : undefined;
    if (!session) return null;
    if (session.expires <= this.now()) {
      this.sessions.delete(id);
      return null;
    }
    return session;
  }

  destroy(id) {
    if (id) this.sessions.delete(id);
  }

  prune() {
    const now = this.now();
    for (const [id, session] of this.sessions) if (session.expires <= now) this.sessions.delete(id);
  }

  locked(ip) {
    const entry = this.failures.get(ip);
    if (!entry) return false;
    if (this.now() - entry.first > SIGNIN_WINDOW_MS) {
      this.failures.delete(ip);
      return false;
    }
    return entry.count >= SIGNIN_MAX_FAILURES;
  }

  fail(ip) {
    const entry = this.failures.get(ip);
    if (!entry || this.now() - entry.first > SIGNIN_WINDOW_MS) this.failures.set(ip, { first: this.now(), count: 1 });
    else entry.count += 1;
  }

  succeed(ip) {
    this.failures.delete(ip);
  }
}

function createFrontServer(config, log = console) {
  const upstream = new URL(config.apiUrl);
  const client = upstream.protocol === 'https:' ? https : http;
  const agentOptions = { keepAlive: true };
  if (config.caFile) agentOptions.ca = fs.readFileSync(config.caFile);
  const agent = new client.Agent(agentOptions);
  const sessions = new SessionStore();
  const files = {};
  for (const [route, [name, type]] of Object.entries(STATIC_FILES)) {
    files[route] = [fs.readFileSync(path.join(PUBLIC_DIR, name)), type];
  }

  function upstreamRequest(req, { method, pathname, token, body, idempotent, maxBytes = MAX_UPSTREAM_BYTES }) {
    return new Promise((resolve, reject) => {
      const headers = {
        Accept: 'application/json',
        Authorization: `Bearer ${token}`,
      };
      const ip = clientIp(req);
      if (ip) headers['X-Forwarded-For'] = ip;
      if (body !== undefined) {
        headers['Content-Type'] = 'application/json';
        headers['Content-Length'] = Buffer.byteLength(body);
      }
      if (idempotent) headers['Idempotency-Key'] = crypto.randomUUID();
      const request = client.request({
        protocol: upstream.protocol,
        hostname: upstream.hostname,
        port: upstream.port || undefined,
        method,
        path: pathname,
        headers,
        agent,
        timeout: config.timeoutMs,
      }, (response) => {
        const chunks = [];
        let size = 0;
        response.on('data', (chunk) => {
          size += chunk.length;
          if (size > maxBytes) {
            response.destroy(new Error('upstream response too large'));
            return;
          }
          chunks.push(chunk);
        });
        response.on('end', () => resolve({
          status: response.statusCode || 502,
          type: String(response.headers['content-type'] || ''),
          disposition: String(response.headers['content-disposition'] || ''),
          truncated: response.headers['x-wm-truncated'] === '1',
          body: Buffer.concat(chunks),
        }));
        response.on('error', reject);
      });
      request.on('timeout', () => request.destroy(new Error('timeout')));
      request.on('error', reject);
      request.end(body);
    });
  }

  async function forward(req, res, options) {
    try {
      const answer = await upstreamRequest(req, options);
      const csv = options.exportFile && answer.type.startsWith('text/csv');
      if (!answer.type.startsWith('application/json') && !csv) {
        send(res, 502, { error: 'api_central_bad_response' });
        return null;
      }
      const extra = {};
      if (options.exportFile && answer.status === 200 && EXPORT_DISPOSITION.test(answer.disposition)) {
        extra['Content-Disposition'] = answer.disposition;
        if (answer.truncated) extra['X-WM-Truncated'] = '1';
      }
      send(res, answer.status, answer.body, csv ? 'text/csv; charset=utf-8' : undefined, extra);
      return answer;
    } catch (err) {
      log.warn(`API_Central request failed: ${err.message}`);
      if (!res.headersSent) send(res, 502, { error: 'api_central_unreachable' });
      return null;
    }
  }

  function sessionCookie(req, value, maxAgeSeconds) {
    const secure = String(req.headers['x-forwarded-proto'] || '').toLowerCase() === 'https' ? '; Secure' : '';
    return `${SESSION_COOKIE}=${value}; HttpOnly; SameSite=Strict; Path=/; Max-Age=${maxAgeSeconds}${secure}`;
  }

  function sameOrigin(req) {
    if (req.headers['x-wm-front'] !== '1') return false;
    const origin = req.headers.origin;
    if (!origin) return true;
    try {
      return new URL(origin).host.toLowerCase() === String(req.headers.host || '').toLowerCase();
    } catch {
      return false;
    }
  }

  async function handleSession(req, res) {
    const cookieId = parseCookies(req.headers.cookie)[SESSION_COOKIE];
    if (req.method === 'GET' || req.method === 'HEAD') {
      send(res, 200, { signedIn: Boolean(sessions.get(cookieId)) });
      return;
    }
    if (!sameOrigin(req)) {
      send(res, 403, { error: 'forbidden' });
      return;
    }
    if (req.method === 'DELETE') {
      sessions.destroy(cookieId);
      send(res, 200, { signedIn: false }, undefined, { 'Set-Cookie': sessionCookie(req, '', 0) });
      return;
    }
    if (req.method !== 'POST') {
      send(res, 405, { error: 'method_not_allowed' }, undefined, { Allow: 'GET, POST, DELETE' });
      return;
    }
    const ip = clientIp(req);
    if (sessions.locked(ip)) {
      send(res, 429, { error: 'too_many_attempts', detail: 'Too many failed sign-ins. Wait 5 minutes.' });
      return;
    }
    let token;
    try {
      token = parseJson(await readBody(req)).token;
    } catch (err) {
      send(res, err.status || 400, { error: 'bad_request' });
      return;
    }
    if (typeof token !== 'string' || !token.trim() || token.length > 512) {
      send(res, 400, { error: 'token_required' });
      return;
    }
    let answer;
    try {
      answer = await upstreamRequest(req, { method: 'GET', pathname: '/api/v1/whoami', token: token.trim() });
    } catch (err) {
      log.warn(`API_Central request failed: ${err.message}`);
      send(res, 502, { error: 'api_central_unreachable' });
      return;
    }
    let scope = null;
    try {
      scope = answer.status === 200 ? JSON.parse(answer.body.toString('utf-8')).scope : null;
    } catch {
      scope = null;
    }
    if (scope !== 'admin') {
      sessions.fail(ip);
      send(res, 401, { error: scope === 'read' ? 'read_only_token' : 'wrong_token' });
      return;
    }
    sessions.succeed(ip);
    const id = sessions.create(token.trim());
    send(res, 200, { signedIn: true }, undefined, { 'Set-Cookie': sessionCookie(req, id, SESSION_TTL_MS / 1000) });
  }

  async function handleWrite(req, res, pathname) {
    if (!sameOrigin(req)) {
      send(res, 403, { error: 'forbidden' });
      return;
    }
    const cookieId = parseCookies(req.headers.cookie)[SESSION_COOKIE];
    const session = sessions.get(cookieId);
    if (!session) {
      send(res, 401, { error: 'sign_in_required' });
      return;
    }
    let body;
    try {
      const raw = await readBody(req);
      body = req.method === 'DELETE' ? undefined : JSON.stringify(parseJson(raw));
    } catch (err) {
      send(res, err.status || 400, { error: 'bad_request' });
      return;
    }
    const answer = await forward(req, res, { method: req.method, pathname, token: session.token, body, idempotent: true });
    if (answer && answer.status === 401) sessions.destroy(cookieId);
  }

  const server = http.createServer((req, res) => {
    let url;
    try {
      url = new URL(req.url, 'http://front.local');
    } catch {
      send(res, 400, { error: 'bad_request' });
      return;
    }
    if (url.pathname === '/healthz') {
      send(res, 200, { status: 'ok', service: 'WM_Front' });
      return;
    }
    if (url.pathname === '/session') {
      handleSession(req, res).catch((err) => {
        log.warn(`Session request failed: ${err.message}`);
        if (!res.headersSent) send(res, 500, { error: 'internal_error' });
      });
      return;
    }
    if (url.pathname.startsWith('/api/')) {
      if (url.search.length > MAX_QUERY) {
        send(res, 404, { error: 'not_found' });
        return;
      }
      if (req.method === 'GET' || req.method === 'HEAD') {
        if (!API_PATH.test(url.pathname)) {
          send(res, 404, { error: 'not_found' });
          return;
        }
        const exportFile = url.pathname === EXPORT_PATH;
        const withSession = url.pathname === '/api/v1/events' || exportFile;
        const session = withSession ? sessions.get(parseCookies(req.headers.cookie)[SESSION_COOKIE]) : null;
        forward(req, res, { method: 'GET', pathname: url.pathname + url.search,
          token: session ? session.token : config.readToken,
          exportFile, maxBytes: exportFile ? MAX_EXPORT_BYTES : MAX_UPSTREAM_BYTES });
        return;
      }
      const allowed = WRITE_ROUTES.some(([method, pattern]) => method === req.method && pattern.test(url.pathname));
      if (!allowed || url.search) {
        send(res, 405, { error: 'method_not_allowed' });
        return;
      }
      handleWrite(req, res, url.pathname).catch((err) => {
        log.warn(`Write request failed: ${err.message}`);
        if (!res.headersSent) send(res, 500, { error: 'internal_error' });
      });
      return;
    }
    if (req.method !== 'GET' && req.method !== 'HEAD') {
      send(res, 405, { error: 'method_not_allowed' }, undefined, { Allow: 'GET' });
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
  server.sessions = sessions;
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

module.exports = { createFrontServer, loadConfig, API_PATH, WRITE_ROUTES, SessionStore };
