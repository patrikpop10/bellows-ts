/**
 * Live integration & cross-version tests against REAL `bell serve` processes.
 * Run only via `npm run test:live` (vitest.live.config.ts) — never in default `npm test` / `bun test`.
 *
 * Env overrides:
 *   BELLOW_REPO_DIR (path to bellows checkout), BELL_BIN (NativeAOT bell path),
 *   OLD_BELL_BIN (pre-change baseline bell binary for TCP cross-version test),
 *   OLD_BTS_TGZ (old bellows-ts 0.1.0 tarball path; defaults to ../bellows-draw/vendor/...).
 */
import { describe, expect, it, beforeAll, afterAll } from 'vitest';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import {
  ensureBellBuilt,
  spawnBell,
  runBellCli,
  spawnBellCli,
  getJson,
  waitUntil,
  tarballToFileUrl,
  cleanupAllSpawned,
} from './bell-harness.mjs';
import { BellowsClient } from '../src/index.js';

beforeAll(() => {
  ensureBellBuilt();
}, 120_000);

afterAll(async () => {
  await cleanupAllSpawned();
});

const dec = new TextDecoder();
const enc = new TextEncoder();

describe('live `bell` over native WebSocket + TCP (bellows-ts 0.2.0)', () => {
  it('connects over WS + TCP simultaneously, cross-delivers, queue-groups, and authenticates via START.token', async () => {
    const tok = 'live-secret-token';
    const b = await spawnBell({ token: tok, serverId: 'live-ws-a' });
    try {
      // Wrong token refused with AUTH_FAILED and does not hang
      await expect(
        BellowsClient.connect(`ws://127.0.0.1:${b.ports.ws}/bwp`, { token: 'wrong-token', connectTimeoutMs: 4_000 }),
      ).rejects.toBeTruthy();

      const wsClient = await BellowsClient.connect(`ws://127.0.0.1:${b.ports.ws}/bwp`, { token: tok });
      const tcpClient = await BellowsClient.connect('127.0.0.1', b.ports.tcp, { token: tok });
      try {
        expect(wsClient.info?.serverId).toBe('live-ws-a');
        expect(tcpClient.info?.serverId).toBe('live-ws-a');

        // WS wildcard sub, TCP publisher
        const wsGot: Array<{ subject: string; text: string }> = [];
        wsClient.subscribe('orders.>', (m) => wsGot.push({ subject: m.subject, text: dec.decode(m.payload) }));
        // TCP sub, WS publisher
        const tcpGot: string[] = [];
        tcpClient.subscribe('from.ws', (m) => tcpGot.push(dec.decode(m.payload)));

        // Server-side subscription registration gates via /varz
        await wsClient.ping(3_000); await tcpClient.ping(3_000);

        tcpClient.publish('orders.eu.1', enc.encode('order-1'));
        wsClient.publish('from.ws', enc.encode('ping-from-ws'));
        await waitUntil(() => wsGot.length >= 1 && tcpGot.length >= 1, 'cross deliveries');
        expect(wsGot[0]).toEqual({ subject: 'orders.eu.1', text: 'order-1' });
        expect(tcpGot[0]).toBe('ping-from-ws');

        // Request/reply WS caller -> TCP responder (gate responder registration before requesting!)
        tcpClient.subscribe('svc.square', (m) => {
          const n = Number(dec.decode(m.payload));
          tcpClient.publish(m.replyTo!, enc.encode(String(n * n)));
        });
        await tcpClient.ping(3_000);
        const reply = await wsClient.request('svc.square', enc.encode('9'), 4_000);
        expect(dec.decode(reply.payload)).toBe('81');

        // Shared queue group between TCP & WS client members (server-side gate before publish)
        let wsQ = 0, tcpQ = 0;
        wsClient.subscribe('jobs.q', () => { wsQ++; }, { queue: 'g' });
        tcpClient.subscribe('jobs.q', () => { tcpQ++; }, { queue: 'g' });
        await wsClient.ping(3_000); await tcpClient.ping(3_000);
        for (let i = 0; i < 40; i++) tcpClient.publish('jobs.q', enc.encode('j' + i));
        await waitUntil(() => wsQ > 0 && tcpQ > 0 && wsQ + tcpQ === 40, `queue conservation + both served (wsQ=${wsQ} tcpQ=${tcpQ})`);
        expect(wsQ > 0 && tcpQ > 0).toBe(true);

        // Manual ping on both
        await wsClient.ping(3_000);
        await tcpClient.ping(3_000);
      } finally {
        await wsClient.close();
        await tcpClient.close();
      }
    } finally {
      const r = await b.stopGracefully();
      expect(r.code).toBe(0);
    }
  });

  it('auto-reconnects across real bell SIGTERM drain and restart on the same ports (replaying subscriptions)', async () => {
    const tok = 'restart-tok';
    const b1 = await spawnBell({ token: tok, serverId: 'restart-node' });
    const ports = { ...b1.ports };
    const wsUrl = `ws://127.0.0.1:${ports.ws}/bwp`;

    let reconnectedCount = 0;
    let resolveReconnected!: () => void;
    let recPromise = new Promise<void>((r) => { resolveReconnected = r; });

    const client = await BellowsClient.connect(wsUrl, {
      token: tok,
      autoReconnect: true,
      reconnectBackoffMs: 50,
      reconnectMaxBackoffMs: 250,
      connectTimeoutMs: 2_000,
      onReconnected: () => {
        reconnectedCount++;
        resolveReconnected();
      },
    });
    let got = 0;
    let b2: Awaited<ReturnType<typeof spawnBell>> | null = null;
    try {
      client.subscribe('restart.stream', () => { got++; });
      await client.ping(3_000);

      // Graceful broker SIGTERM -> CLOSE(SHUTDOWN) + drain -> exit 0
      const r1 = await b1.stopGracefully();
      expect(r1.code).toBe(0);
      expect(b1.ports.ws).toBe(ports.ws);

      // Restart a fresh bell process on the exact same TCP/WS/ops ports
      b2 = await spawnBell({ port: ports.tcp, wsPort: ports.ws, opsPort: ports.ops, token: tok, serverId: 'restart-node' });

      const race = await Promise.race([
        recPromise.then(() => true),
        new Promise<boolean>((r) => setTimeout(() => r(false), 12_000)),
      ]);
      expect(race).toBe(true);
      expect(reconnectedCount).toBe(1);
      expect(client.state).toBe('open');

      // Publish from a fresh TCP connection to restarted broker -> replayed WS subscription receives
      // Gate on B2 having processed the replayed SUB (fresh B2 starts at 0 local subscriptions)
      const endSub = Date.now() + 8_000;
      while (Date.now() < endSub) {
        const v = await getJson(ports.ops!, '/varz');
        if (Number(v.subscriptions) === 1) break;
        await new Promise((r) => setTimeout(r, 20));
      }
      expect(Number((await getJson(ports.ops!, '/varz')).subscriptions)).toBe(1);

      const pub = await BellowsClient.connect('127.0.0.1', ports.tcp, { token: tok });
      try {
        pub.publish('restart.stream', enc.encode('post-restart'));
        await waitUntil(() => got >= 1, 'message delivered on replayed subscription after broker restart');
        expect(got).toBe(1);
      } finally {
        await pub.close();
      }
    } finally {
      await client.close();
      await b1.forceCleanup();
      if (b2) await b2.forceCleanup();
    }
  });

  it('detects frozen (SIGSTOP) broker via heartbeat in milliseconds and recovers after SIGCONT', async () => {
    if (process.platform !== 'linux') {
      console.log('skipping SIGSTOP heartbeat leg on non-Linux platform');
      return;
    }
    const b = await spawnBell({ serverId: 'sigstop-node' });
    let resolveRec!: () => void;
    const recP = new Promise<void>((r) => { resolveRec = r; });
    const reconnectingCauses: Array<{ reason?: number; message?: string }> = [];

    const client = await BellowsClient.connect(`ws://127.0.0.1:${b.ports.ws}/bwp`, {
      autoReconnect: true,
      heartbeatIntervalMs: 60,
      heartbeatTimeoutMs: 180,
      reconnectBackoffMs: 80,
      reconnectMaxBackoffMs: 200,
      connectTimeoutMs: 700,
      onReconnecting: (info) => reconnectingCauses.push(info.cause),
      onReconnected: () => resolveRec(),
    });

    try {
      let delivered = 0;
      client.subscribe('alive.after.freeze', () => { delivered++; });
      process.kill(b.pid!, 'SIGSTOP');

      // Client must detect missing PONGs while socket is still open (no TCP RST/FIN!)
      await waitUntil(() => reconnectingCauses.length >= 1, 'heartbeat timeout triggered reconnecting', 5_000);
      expect(reconnectingCauses[0]!.reason).toBe(10); // HEARTBEAT_MISSED

      await new Promise((r) => setTimeout(r, 300)); // broker still frozen — dials time out / fail cleanly
      process.kill(b.pid!, 'SIGCONT');

      const ok = await Promise.race([
        recP.then(() => true),
        new Promise<boolean>((r) => setTimeout(() => r(false), 12_000)),
      ]);
      expect(ok).toBe(true);
      expect(client.state).toBe('open');

      // Publish via `bell pub` CLI on TCP after recovery -> replayed WS subscription receives.
      // Converge on actual delivery (bounded retries cover the ms window before server processes SUB).
      const deadline = Date.now() + 5_000;
      while (delivered === 0 && Date.now() < deadline) {
        await runBellCli(
          ['pub', 'alive.after.freeze', 'thawed', '--url', `127.0.0.1:${b.ports.tcp}`],
          { timeoutMs: 8_000 },
        );
        await new Promise((r) => setTimeout(r, 80));
      }
      expect(delivered).toBeGreaterThan(0);
      expect(client.state).toBe('open');
    } finally {
      try { process.kill(b.pid!, 'SIGCONT'); } catch { /* ignore */ }
      await client.close();
      await b.forceCleanup();
    }
  });

  it('1,500 sequential request() calls do not exhaust broker default MaxSubscriptions (1024)', async () => {
    const b = await spawnBell({ serverId: 'many-requests-node' });
    const c = await BellowsClient.connect(`ws://127.0.0.1:${b.ports.ws}/bwp`, { heartbeat: false });
    const cTcp = await BellowsClient.connect('127.0.0.1', b.ports.tcp);
    try {
      cTcp.subscribe('svc.echo.many', (m) => {
        if (m.replyTo) cTcp.publish(m.replyTo, m.payload);
      });
      await cTcp.ping(3_000); // registration barrier
      for (let i = 0; i < 1_500; i++) {
        const r = await c.request('svc.echo.many', enc.encode(String(i)), 3_000);
        if (dec.decode(r.payload) !== String(i)) throw new Error(`mismatch at ${i}`);
      }
      expect(c.state).toBe('open');
      // Server should have cleaned up all inbox subs (only 1 responder sub remains on broker)
      const v = await getJson(b.ports.ops!, '/varz');
      expect(Number(v.subscriptions)).toBe(1);
    } finally {
      await c.close();
      await cTcp.close();
      await b.forceCleanup();
    }
  });

  it('cross-language interop with real C# `bell` CLI (sub/pub/req) against browser-like WS client', async () => {
    const tok = 'cli-tok';
    const b = await spawnBell({ token: tok });
    const wsClient = await BellowsClient.connect(`ws://127.0.0.1:${b.ports.ws}/bwp`, { token: tok });
    const subProc = spawnBellCli(
      ['sub', 'from.ts.ws', '--count', '2', '--url', `127.0.0.1:${b.ports.tcp}`],
      { token: tok },
    );
    try {
      // Gate on server registration of the CLI sub via /varz before publishing (at-most-once safe!)
      await (async () => { const end = Date.now() + 10_000; while (Date.now() < end) { const v = await getJson(b.ports.ops!, '/varz'); if (Number(v.subscriptions) >= 1) return; await new Promise((r) => setTimeout(r, 20)); } throw new Error('CLI sub never registered'); })();
      wsClient.publish('from.ts.ws', enc.encode('one-from-ts'));
      wsClient.publish('from.ts.ws', enc.encode('two-from-ts'));
      const subCode = await Promise.race([
        subProc.exit,
        new Promise<number>((r) => setTimeout(() => r(-1), 8_000)),
      ]);
      expect(subCode).toBe(0);
      expect(subProc.stdout()).toContain('one-from-ts');
      expect(subProc.stdout()).toContain('two-from-ts');

      // Reverse: `bell pub` CLI -> TS WS subscriber
      let wsReceived = '';
      await new Promise((r) => setTimeout(r, 50));
      const s = wsClient.subscribe('to.ts.ws', (m) => { wsReceived = dec.decode(m.payload); });
      await wsClient.ping(3_000);
      const pubR = await runBellCli(
        ['pub', 'to.ts.ws', 'hello-cli', '--url', `127.0.0.1:${b.ports.tcp}`],
        { token: tok },
      );
      expect(pubR.code).toBe(0);
      await waitUntil(() => wsReceived === 'hello-cli', 'WS received from bell pub');
      s.unsubscribe();
      await wsClient.ping(3_000);

      // `bell req` CLI -> TS WS responder over replyTo
      wsClient.subscribe('cli.echo.svc', (m) => {
        if (m.replyTo) wsClient.publish(m.replyTo, enc.encode('reply:' + dec.decode(m.payload)));
      });
      await wsClient.ping(3_000);
      const reqR = await runBellCli(
        ['req', 'cli.echo.svc', 'ping', '--url', `127.0.0.1:${b.ports.tcp}`],
        { token: tok },
      );
      expect(reqR.code).toBe(0);
      expect(reqR.stdout).toContain('reply:ping');
    } finally {
      await subProc.stop();
      await wsClient.close();
      await b.forceCleanup();
    }
  });

  it('cross-version: new TS client works over TCP with pre-change baseline bell binary', async () => {
    const oldBell = process.env.OLD_BELL_BIN ?? '/tmp/opencode/baselines/bell-aot/Bellows.Cli';
    if (!fs.existsSync(oldBell)) {
      console.log(`skipping pre-change binary interop (OLD_BELL_BIN not found at ${oldBell})`);
      return;
    }
    const old = await spawnBell({ wsPort: null, binaryOverride: oldBell, serverId: 'pre-change-bell' });
    try {
      // Old binary has no WS lane; verify WS is not open on it while new TS client uses TCP normally
      expect(old.ports.ws).toBeNull();
      const c = await BellowsClient.connect('127.0.0.1', old.ports.tcp, { heartbeat: true });
      try {
        const got: string[] = [];
        c.subscribe('old.compat', (m) => got.push(dec.decode(m.payload)));
        await c.ping(3_000);
        c.publish('old.compat', enc.encode('v0.1-interop'));
        await waitUntil(() => got.length === 1, 'pub/sub with pre-change binary');
        await c.ping(3_000); // works with pre-change broker PING/PONG
      } finally {
        await c.close();
      }

      // New TS client auto-reconnects (and heartbeats) over TCP against OLD pre-change broker restart on same port
      let oldTcpPort = old.ports.tcp;
      let reconnectedOld = 0;
      let resolveOldRec!: () => void;
      const oldRecP = new Promise<void>((r) => { resolveOldRec = r; });
      const c2 = await BellowsClient.connect('127.0.0.1', oldTcpPort, {
        autoReconnect: true, reconnectBackoffMs: 50, reconnectMaxBackoffMs: 150,
        heartbeatIntervalMs: 100, heartbeatTimeoutMs: 400,
        onReconnected: () => { reconnectedOld++; resolveOldRec(); },
      });
      try {
        const rStop = await old.stopGracefully();
        expect(rStop.code).toBe(0);
        // Restart baseline binary on same TCP port (no --ws-port flag on old binary)
        const { spawnBell: spawnFn } = await import('./bell-harness.mjs');
        const old2 = await spawnFn({ port: oldTcpPort, wsPort: null, binaryOverride: oldBell, serverId: 'pre-change-bell' });
        try {
          await Promise.race([oldRecP, new Promise((r) => setTimeout(r, 10_000))]);
          expect(reconnectedOld).toBe(1);
          expect(c2.state).toBe('open');
          await c2.ping(3_000);
        } finally {
          await old2.forceCleanup();
        }
      } finally {
        await c2.close();
      }
    } finally {
      await old.forceCleanup();
    }
  });

  it('cross-version: old bellows-ts 0.1.0 client works against NEW bell over TCP', async () => {
    let tgz = process.env.OLD_BTS_TGZ ?? path.resolve('../bellows-draw/vendor/bellows-ts-0.1.0.tgz');
    if (!fs.existsSync(tgz)) {
      // Try fetching the committed vendored tarball from GitHub raw (public repo, CI fallback)
      const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'bts-oldtgz-'));
      tgz = path.join(tmp, 'bellows-ts-0.1.0.tgz');
      try {
        execFileSync('curl', [
          '-fsSL', '-o', tgz,
          'https://raw.githubusercontent.com/patrikpop10/bellows-draw/main/vendor/bellows-ts-0.1.0.tgz',
        ], { timeout: 20_000 });
      } catch {
        console.log('skipping old 0.1.0 client check (tarball not present and download unavailable)');
        return;
      }
    }
    const oldPkg = tarballToFileUrl(tgz);
    const oldMod = await import(/* @vite-ignore */ oldPkg.url);
    const OldClient = oldMod.BellowsClient as typeof BellowsClient;

    const b = await spawnBell({ serverId: 'new-bell-old-client' });
    try {
      const c = await OldClient.connect('127.0.0.1', b.ports.tcp, { connectTimeoutMs: 4_000 });
      try {
        let got = '';
        c.subscribe('new.server.old.client', (m) => { got = dec.decode(m.payload); });
        // Old client has no auto-reconnect — verify normal live ops against new bell
        await (async () => { const end = Date.now() + 8_000; while (Date.now() < end) { const v = await getJson(b.ports.ops!, '/varz'); if (Number(v.subscriptions) >= 1) return; await new Promise((r) => setTimeout(r, 20)); } })();
        c.publish('new.server.old.client', enc.encode('hello-from-0.1.0'));
        await waitUntil(() => got === 'hello-from-0.1.0', 'old 0.1.0 client pub/sub with new bell');
      } finally {
        await c.close();
      }
    } finally {
      await b.forceCleanup();
    }
  });
});

