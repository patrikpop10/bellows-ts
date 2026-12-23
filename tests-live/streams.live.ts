/**
 * Live `bellows-ts/streams` integration tests against REAL `bell` + `bstreams` processes:
 *  - TCP (Node entry, `bellows-ts`) full control flow: confirmed publish, pull fetch/ack/filter,
 *    push subscribe with auto-ack after handler resolution.
 *  - Native WebSocket (browser entry, `bellows-ts/browser` in browsers/Node >=22; cross-transport
 *    delivery from the TCP bstreams sidecar to a WS subscriber): pull + push.
 * Run only via `npm run test:live` (tests-live/*.live.ts); skips never — requires real binaries.
 */
import { describe, expect, it, beforeAll, afterAll } from 'vitest';
import { ensureBellBuilt, spawnBell, cleanupAllSpawned } from './bell-harness.mjs';
import { buildStreamsCli, spawnStreamsDaemon, cleanupAllStreams } from './streams-harness.mjs';
import { BellowsClient as TcpClient } from '../src/index.js';
import { BellowsClient as BrowserClient } from '../src/browser.js';
import { StreamsClient } from '../src/streams.js';

const enc = new TextEncoder();
const dec = new TextDecoder();

const STREAMS_CONFIG = {
  apiPrefix: '$STREAM.',
  segmentBytes: 4096,
  syncMs: 10,
  streams: [{ name: 'LIVE', subjects: ['live.*'] }],
};

beforeAll(() => {
  ensureBellBuilt();
  buildStreamsCli();
}, 120_000);

afterAll(async () => {
  await cleanupAllStreams();
  await cleanupAllSpawned();
});

async function waitInfo(streams) {
  const deadline = Date.now() + 12_000;
  let lastErr;
  while (Date.now() < deadline) {
    try {
      const info = await streams.info(1500);
      if (info.ok) return info;
    } catch (e) {
      lastErr = e;
    }
    await new Promise((r) => setTimeout(r, 60));
  }
  throw new Error(`bstreams INFO never became reachable: ${String(lastErr)}`);
}

async function waitUntil(cond, what, ms = 8000) {
  const deadline = Date.now() + ms;
  while (!(await cond())) {
    if (Date.now() >= deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 20));
  }
}

describe('live bell + bstreams: bellows-ts/streams over TCP and native WebSocket', () => {
  it('TCP: confirmed publish, pull fetch/ack/filter, push subscribe auto-ack', async () => {
    const bell = await spawnBell({ serverId: 'streams-live-tcp' });
    let daemon = null;
    let client = null;
    try {
      daemon = await spawnStreamsDaemon({ bellPort: bell.ports.tcp, config: STREAMS_CONFIG });
      client = await TcpClient.connect('127.0.0.1', bell.ports.tcp, {
        heartbeat: false,
        requestTimeoutMs: 4_000,
      });
      const streams = new StreamsClient(client);
      await waitInfo(streams);

      const pub1 = await streams.publish('LIVE', 'live.a', enc.encode('one'));
      expect(pub1.seq).toBe(1n);
      expect(pub1.synced).toBe(false);
      const pub2 = await streams.publish('LIVE', 'live.a', enc.encode('two'), { sync: true });
      expect(pub2.seq).toBe(2n);
      expect(pub2.synced).toBe(true);
      const pub3 = await streams.publish('LIVE', 'live.skip', enc.encode('skip'));
      expect(pub3.seq).toBe(3n);
      const pub4 = await streams.publish('LIVE', 'live.a', enc.encode('three'), { msgId: 77n });
      expect(pub4.seq).toBe(4n);
      expect(pub4.deduplicated).toBe(false);
      const dup = await streams.publish('LIVE', 'live.a', enc.encode('ignored'), { msgId: 77n });
      expect(dup.seq).toBe(4n);
      expect(dup.deduplicated).toBe(true);

      const created = await streams.createConsumer('LIVE', 'pull1', {
        ephemeral: true,
        filterSubject: 'live.a',
        start: 'first',
      });
      expect(created.ackSeq).toBe(0);
      expect(created.firstSeq).toBe(1);
      const batch = await streams.fetch('LIVE', 'pull1', { maxMessages: 10 });
      expect(batch.records.map((r) => r.seq)).toEqual([1n, 2n, 4n]);
      expect(batch.records.map((r) => dec.decode(r.payload))).toEqual(['one', 'two', 'three']);
      expect(batch.leaseFrom).toBe(1n);
      expect(batch.leaseTo).toBe(4n); // filtered seq 3 covered by the serial lease
      const acked = await streams.fetch('LIVE', 'pull1', { ackSeq: 4n, maxMessages: 10 });
      expect(acked.records).toHaveLength(0);
      expect(acked.ackSeq).toBe(4n);
      await streams.deleteConsumer('LIVE', 'pull1');

      // push: auto-ack after the handler promise resolves
      const got = [];
      const sub = streams.subscribePush('deliver.tcp', (env) => {
        got.push({ seq: env.seq, text: dec.decode(env.payload), attempts: env.attempts });
        return Promise.resolve();
      });
      await client.ping(3000);
      await streams.createConsumer('LIVE', 'push1', {
        ephemeral: true,
        filterSubject: 'live.a',
        start: 'first',
        push: { deliverSubject: 'deliver.tcp', maxInFlight: 1, ackWaitMs: 2000, ackPolicy: 'explicit' },
      });
      await waitUntil(async () => {
        if (got.length !== 3) return false;
        const info = await streams.info();
        const c = info.consumers.find((x) => x.name === 'push1');
        return Boolean(c && c.ackFloor === 4 && c.inFlight === 0 && c.parked === 0);
      }, 'push1 delivered + auto-acked 3 records');
      expect(got.map((g) => g.seq)).toEqual([1n, 2n, 4n]);
      expect(got.map((g) => g.text)).toEqual(['one', 'two', 'three']);
      expect(got.every((g) => g.attempts === 1)).toBe(true);
      sub.unsubscribe();
      await streams.deleteConsumer('LIVE', 'push1');

      const info = await streams.info();
      expect(info.streams.find((s) => s.name === 'LIVE')?.lastSeq).toBe(4);
      expect(info.consumers).toHaveLength(0);
    } finally {
      if (client) await client.close();
      if (daemon) {
        const res = await daemon.stopGracefully(6000);
        expect(res.code).toBe(0);
      }
      await bell.forceCleanup();
    }
  });

  it('WebSocket (browser build): pull + push across the TCP bstreams sidecar', async () => {
    const bell = await spawnBell({ serverId: 'streams-live-ws' });
    let daemon = null;
    let client = null;
    try {
      daemon = await spawnStreamsDaemon({ bellPort: bell.ports.tcp, config: STREAMS_CONFIG });
      client = await BrowserClient.connect(`ws://127.0.0.1:${bell.ports.ws}/bwp`, {
        heartbeat: false,
        requestTimeoutMs: 4_000,
      });
      const streams = new StreamsClient(client);
      await waitInfo(streams);

      // pull over native WebSocket against the TCP-attached sidecar
      await streams.createConsumer('LIVE', 'wspull', {
        ephemeral: true,
        filterSubject: 'live.ws',
        start: 'last',
      });
      const pub1 = await streams.publish('LIVE', 'live.ws', enc.encode('ws-a'));
      const pub2 = await streams.publish('LIVE', 'live.ws', enc.encode('ws-b'));
      expect([pub1.seq, pub2.seq]).toEqual([1n, 2n]);
      const batch = await streams.fetch('LIVE', 'wspull', { maxMessages: 10 });
      expect(batch.records.map((r) => r.seq)).toEqual([1n, 2n]);
      expect(batch.records.map((r) => dec.decode(r.payload))).toEqual(['ws-a', 'ws-b']);
      const done = await streams.fetch('LIVE', 'wspull', { ackSeq: 2n, maxMessages: 10 });
      expect(done.ackSeq).toBe(2n);
      await streams.deleteConsumer('LIVE', 'wspull');

      // push delivery to a WS subscriber (cross-transport: bstreams dials bell over TCP)
      const got = [];
      const sub = streams.subscribePush('deliver.ws', (env) => {
        got.push({ seq: env.seq, text: dec.decode(env.payload), redelivered: env.redelivered });
        return Promise.resolve();
      });
      await client.ping(3000);
      await streams.createConsumer('LIVE', 'wspush', {
        ephemeral: true,
        filterSubject: 'live.ws',
        start: 'last',
        push: { deliverSubject: 'deliver.ws', maxInFlight: 1, ackWaitMs: 2000, ackPolicy: 'explicit' },
      });
      await streams.publish('LIVE', 'live.ws', enc.encode('ws-push-1'));
      await streams.publish('LIVE', 'live.ws', enc.encode('ws-push-2'));
      await waitUntil(async () => {
        if (got.length !== 2) return false;
        const info = await streams.info();
        const c = info.consumers.find((x) => x.name === 'wspush');
        return Boolean(c && c.ackFloor === 4 && c.inFlight === 0);
      }, 'WS push consumer delivered + auto-acked 2 records');
      expect(got.map((g) => g.seq)).toEqual([3n, 4n]);
      expect(got.map((g) => g.text)).toEqual(['ws-push-1', 'ws-push-2']);
      expect(got.every((g) => !g.redelivered)).toBe(true);
      sub.unsubscribe();
      await streams.deleteConsumer('LIVE', 'wspush');
    } finally {
      if (client) await client.close();
      if (daemon) {
        const res = await daemon.stopGracefully(6000);
        expect(res.code).toBe(0);
      }
      await bell.forceCleanup();
    }
  });
});
