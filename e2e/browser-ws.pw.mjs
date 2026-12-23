/**
 * Real Chromium browser tests for `bellows-ts` over native `bell --ws-port`.
 *
 * Builds an EXTERNAL consumer project (temp dir) that `npm install`s the packed
 * `bellows-ts-0.2.0.tgz` and bundles `import { BellowsClient } from 'bellows-ts'` with Vite —
 * so package `exports` + `browser` condition resolution is exercised for real, not aliased.
 * Asserts bundle purity (zero node:* modules, Node client shim never bundled, zero Vite
 * browser-external/polyfill warnings), then runs real browser native WebSocket tests against
 * real `bell serve` processes.
 */
import { test, expect } from '@playwright/test';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import http from 'node:http';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { build as viteBuild } from 'vite';
import {
  ensureBellBuilt,
  spawnBell,
  getJson,
  cleanupAllSpawned,
} from '../tests-live/bell-harness.mjs';
import { BellowsClient as NodeBellowsClient } from '../dist/index.js';

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

let tempRoot = '';
let staticServer = null;
let httpOrigin = '';

async function buildExternalBrowserBundle() {
  tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'bts-browser-consumer-'));

  // 1. Pack library tarball (dist already built by test:browser script).
  const packOut = execFileSync('npm', ['pack', '--ignore-scripts', '--pack-destination', tempRoot], {
    cwd: repoRoot,
    encoding: 'utf8',
  });
  const tgzName = packOut.trim().split('\n').pop().trim();
  const tgzPath = path.join(tempRoot, tgzName);

  // 2. External consumer project installing the tarball.
  const consumer = path.join(tempRoot, 'consumer');
  fs.mkdirSync(path.join(consumer, 'src'), { recursive: true });
  fs.writeFileSync(
    path.join(consumer, 'package.json'),
    JSON.stringify(
      {
        name: 'bellows-browser-consumer-test',
        private: true,
        type: 'module',
        dependencies: { 'bellows-ts': `file:${tgzPath}` },
      },
      null,
      2,
    ),
  );
  execFileSync('npm', ['install', '--ignore-scripts', '--no-audit', '--no-fund'], {
    cwd: consumer,
    stdio: 'inherit',
  });

  fs.writeFileSync(
    path.join(consumer, 'src/main.js'),
    `import { BellowsClient, ConnectionClosedError, ServerClosedError } from 'bellows-ts';
window.Bwp = { BellowsClient, ConnectionClosedError, ServerClosedError };
`,
  );

  const warnings = [];
  const distDir = path.join(consumer, 'dist');
  await viteBuild({
    root: consumer,
    logLevel: 'warn',
    customLogger: {
      info: () => {},
      warn: (m) => { warnings.push(String(m)); },
      warnOnce: (m) => { warnings.push(String(m)); },
      error: (m) => { warnings.push('ERROR: ' + String(m)); },
      clearScreen: () => {},
      hasErrorLogged: () => false,
      hasWarned: () => warnings.length > 0,
    },
    build: {
      outDir: distDir,
      emptyOutDir: true,
      minify: false,
      lib: {
        entry: path.join(consumer, 'src/main.js'),
        formats: ['es'],
        fileName: 'app',
      },
    },
  });

  const bundlePath = path.join(distDir, 'app.js');
  const code = fs.readFileSync(bundlePath, 'utf8');

  // Hard purity gates on the actual emitted browser bundle:
  expect(code).not.toContain('node:net');
  expect(code).not.toContain('node:crypto');
  expect(code).not.toContain('node:buffer');
  // Node `client.js` shim has its own marker comment — proves browser condition picked browser.js -> client-core.js.
  expect(code).not.toContain('Node-oriented entry module');
  expect(code).toContain('Same-tick write coalescing');
  expect(code).toContain('binaryType');
  const badWarnings = warnings.filter((w) => /node:|browser-external|polyfill|Could not resolve/i.test(w));
  expect(badWarnings).toEqual([]);

  fs.writeFileSync(
    path.join(distDir, 'index.html'),
    '<!doctype html><html><head><meta charset="utf-8"><title>bellows-ts browser e2e</title></head><body><script type="module" src="/app.js"></script></body></html>',
  );

  staticServer = http.createServer((req, res) => {
    const p = req.url === '/' ? '/index.html' : req.url.split('?')[0];
    const f = path.join(distDir, p);
    if (!fs.existsSync(f)) { res.writeHead(404); res.end('not found'); return; }
    const type = f.endsWith('.js') ? 'text/javascript' : 'text/html';
    res.writeHead(200, { 'Content-Type': type });
    res.end(fs.readFileSync(f));
  });
  await new Promise((resolve) => staticServer.listen(0, '127.0.0.1', resolve));
  httpOrigin = `http://127.0.0.1:${staticServer.address().port}`;
}

test.beforeAll(async () => {
  ensureBellBuilt();
  await buildExternalBrowserBundle();
}, 120_000);

test.afterAll(async () => {
  await cleanupAllSpawned();
  if (staticServer) await new Promise((r) => staticServer.close(r));
  if (tempRoot) fs.rmSync(tempRoot, { recursive: true, force: true });
});

async function newCleanPage(browser) {
  const context = await browser.newContext();
  const page = await context.newPage();
  const pageErrors = [];
  page.on('pageerror', (e) => pageErrors.push(String(e)));
  await page.goto(httpOrigin + '/');
  await page.waitForFunction(() => Boolean(window.Bwp && window.Bwp.BellowsClient));
  return { context, page, pageErrors };
}

test('real Chromium connects with native WebSocket and exchanges pub/sub & request/reply with Node TCP client', async ({ browser }) => {
  const tok = 'browser-secret';
  const b = await spawnBell({ token: tok, serverId: 'browser-e2e-a' });
  const { context, page, pageErrors } = await newCleanPage(browser);
  let nodeClient = null;
  try {
    nodeClient = await NodeBellowsClient.connect('127.0.0.1', b.ports.tcp, { token: tok });

    const hello = await page.evaluate(async ({ url, token }) => {
      const c = await window.Bwp.BellowsClient.connect(url, { token, heartbeat: true });
      window.__c = c;
      window.__gotFromNode = [];
      window.__sub = c.subscribe('from.node', (m) => {
        window.__gotFromNode.push({ subject: m.subject, text: new TextDecoder().decode(m.payload) });
      });
      await c.ping(); // per-connection registration barrier
      return { serverId: c.info.serverId, state: c.state };
    }, { url: `ws://127.0.0.1:${b.ports.ws}/bwp`, token: tok });
    expect(hello).toEqual({ serverId: 'browser-e2e-a', state: 'open' });

    // Node subscribes from.browser (registration barrier via ping)
    const nodeGot = [];
    nodeClient.subscribe('from.browser', (m) => nodeGot.push(new TextDecoder().decode(m.payload)));
    await nodeClient.ping();

    await page.evaluate(() => {
      window.__b_publish = () => window.__c.publish('from.browser', new TextEncoder().encode('hi-from-browser'));
      window.__b_publish();
    });
    await expect.poll(() => nodeGot, { timeout: 8_000 }).toEqual(['hi-from-browser']);

    nodeClient.publish('from.node', new TextEncoder().encode('hi-from-node'));
    await page.waitForFunction(() => window.__gotFromNode.length === 1, null, { timeout: 8_000 });
    const got = await page.evaluate(() => window.__gotFromNode[0]);
    expect(got).toEqual({ subject: 'from.node', text: 'hi-from-node' });

    // Browser caller -> Node responder request/reply
    nodeClient.subscribe('svc.mul', (m) => {
      const n = Number(new TextDecoder().decode(m.payload));
      nodeClient.publish(m.replyTo, new TextEncoder().encode(String(n * 3)));
    });
    await nodeClient.ping();
    const answer = await page.evaluate(async () => {
      const r = await window.__c.request('svc.mul', new TextEncoder().encode('7'), 5_000);
      return new TextDecoder().decode(r.payload);
    });
    expect(answer).toBe('21');

    // Node caller -> Browser responder request/reply
    await page.evaluate(() => {
      window.__c.subscribe('browser.svc', (m) => {
        if (m.replyTo) window.__c.publish(m.replyTo, new TextEncoder().encode('from-browser:' + new TextDecoder().decode(m.payload)));
      });
      return window.__c.ping();
    });
    const rev = await nodeClient.request('browser.svc', new TextEncoder().encode('ping'), 5_000);
    expect(new TextDecoder().decode(rev.payload)).toBe('from-browser:ping');

    await page.evaluate(() => window.__c.close());
    expect(pageErrors).toEqual([]);
  } finally {
    if (nodeClient) await nodeClient.close();
    await context.close();
    await b.forceCleanup();
  }
});

test('real Chromium auto-reconnects across broker SIGTERM drain and restart on same ports (subscription replay)', async ({ browser }) => {
  const tok = 'browser-restart-tok';
  const b1 = await spawnBell({ token: tok, serverId: 'browser-restart' });
  const ports = { ...b1.ports };
  const { context, page, pageErrors } = await newCleanPage(browser);
  let b2 = null;
  let nodePub = null;
  try {
    await page.evaluate(async ({ url, token }) => {
      window.__msgs = [];
      window.__disc = 0;
      window.__rec = 0;
      const c = await window.Bwp.BellowsClient.connect(url, {
        token,
        autoReconnect: true,
        reconnectBackoffMs: 40,
        reconnectMaxBackoffMs: 200,
        connectTimeoutMs: 1_500,
      });
      window.__c = c;
      c.onDisconnect(() => { window.__disc++; });
      c.onReconnected(() => { window.__rec++; });
      c.subscribe('persist.topic', (m) => window.__msgs.push(new TextDecoder().decode(m.payload)));
      await c.ping();
    }, { url: `ws://127.0.0.1:${ports.ws}/bwp`, token: tok });

    const r1 = await b1.stopGracefully();
    expect(r1.code).toBe(0);

    b2 = await spawnBell({ port: ports.tcp, wsPort: ports.ws, opsPort: ports.ops, token: tok, serverId: 'browser-restart' });
    await page.waitForFunction(() => window.__rec >= 1, null, { timeout: 12_000 });
    expect(await page.evaluate(() => window.__c.state)).toBe('open');
    expect(await page.evaluate(() => window.__disc)).toBeGreaterThanOrEqual(1);

    // Fresh B2 starts with 0 local subscriptions — gate on replayed SUB registered server-side.
    const end = Date.now() + 8_000;
    while (Date.now() < end) {
      const v = await getJson(ports.ops, '/varz');
      if (Number(v.subscriptions) === 1) break;
      await new Promise((r) => setTimeout(r, 20));
    }

    nodePub = await NodeBellowsClient.connect('127.0.0.1', ports.tcp, { token: tok });
    nodePub.publish('persist.topic', new TextEncoder().encode('hello-after-browser-reconnect'));
    await page.waitForFunction(() => window.__msgs.length >= 1, null, { timeout: 8_000 });
    const msgs = await page.evaluate(() => window.__msgs);
    expect(msgs).toContain('hello-after-browser-reconnect');

    await page.evaluate(() => window.__c.close());
    expect(pageErrors).toEqual([]);
  } finally {
    if (nodePub) await nodePub.close();
    await context.close();
    await b1.forceCleanup();
    if (b2) await b2.forceCleanup();
  }
});

test('real Chromium detects frozen (SIGSTOP) broker via heartbeat timeout and recovers after SIGCONT', async ({ browser }) => {
  if (process.platform !== 'linux') {
    test.skip(true, 'SIGSTOP is Linux-only');
    return;
  }
  const b = await spawnBell({ serverId: 'browser-sigstop' });
  const { context, page, pageErrors } = await newCleanPage(browser);
  try {
    await page.evaluate(async (url) => {
      window.__causes = [];
      window.__rec = 0;
      const c = await window.Bwp.BellowsClient.connect(url, {
        autoReconnect: true,
        heartbeatIntervalMs: 80,
        heartbeatTimeoutMs: 250,
        connectTimeoutMs: 600,
        reconnectBackoffMs: 100,
      });
      window.__c = c;
      c.onReconnecting((info) => window.__causes.push({ reason: info.cause.reason ?? -1, message: info.cause.message ?? '' }));
      c.onReconnected(() => { window.__rec++; });
    }, `ws://127.0.0.1:${b.ports.ws}/bwp`);

    process.kill(b.pid, 'SIGSTOP');
    await page.waitForFunction(() => window.__causes.length >= 1, null, { timeout: 6_000 });
    const first = await page.evaluate(() => window.__causes[0]);
    expect(first.reason).toBe(10); // HEARTBEAT_MISSED
    expect(first.message).toContain('heartbeat missed');

    await new Promise((r) => setTimeout(r, 250)); // still frozen — client retry attempts fail/time out
    process.kill(b.pid, 'SIGCONT');

    await page.waitForFunction(() => window.__rec >= 1, null, { timeout: 12_000 });
    expect(await page.evaluate(() => window.__c.state)).toBe('open');

    await page.evaluate(() => window.__c.close());
    expect(pageErrors).toEqual([]);
  } finally {
    try { process.kill(b.pid, 'SIGCONT'); } catch { /* ignore */ }
    await context.close();
    await b.forceCleanup();
  }
});

test('browser wrong/missing token fails AUTH_FAILED cleanly without unhandled page errors', async ({ browser }) => {
  const b = await spawnBell({ token: 'right-token' });
  const { context, page, pageErrors } = await newCleanPage(browser);
  try {
    const res = await page.evaluate(async (url) => {
      try {
        await window.Bwp.BellowsClient.connect(url, { token: 'wrong-token', connectTimeoutMs: 4_000 });
        return { connected: true };
      } catch (e) {
        return { connected: false, reason: e.reason ?? null, name: e.name };
      }
    }, `ws://127.0.0.1:${b.ports.ws}/bwp`);
    expect(res.connected).toBe(false);
    expect(res.reason).toBe(2); // AUTH_FAILED
    expect(pageErrors).toEqual([]);
  } finally {
    await context.close();
    await b.forceCleanup();
  }
});
