/**
 * Auto-reconnect + subscription replay tests against controllable node:net mock TCP brokers —
 * real sockets on ephemeral loopback ports, runs under BOTH Vitest and Bun (no vi.* APIs).
 */
import { createServer, type Server, type Socket } from 'node:net';
import type { AddressInfo } from 'node:net';
import { describe, expect, it } from 'vitest';
import { BellowsClient } from '../src/client.js';
import { ConnectionClosedError, RequestTimeoutError } from '../src/errors.js';
import { encodeFrame, FrameReader } from '../src/wire/frame.js';
import { ByteReader, ByteWriter } from '../src/wire/io.js';
import { CloseReason, FrameKinds, RefMode } from '../src/wire/constants.js';

const HELLO = (() => {
  const body = new ByteWriter(32)
    .u8(1).u8(3).u32(0).u32(1 << 20).u32(5_000).u16(2_000).string('mock-reconnect');
  return encodeFrame(FrameKinds.HELLO, body.finish());
})();
const WELCOME = (() => {
  const body = new ByteWriter(32)
    .u32(0).u32(65_536).u64(77n).u64(88n).string('mock-reconnect');
  return encodeFrame(FrameKinds.WELCOME, body.finish());
})();

type Mode = 'normal' | 'close-auth-failed' | 'refuse' | 'manual-hello';

interface MockConn {
  socket: Socket;
  index: number;
  frames: Array<{ kind: number; body: Uint8Array }>;
  sentHello: boolean;
}

function encClose(reason: number, message: string): Uint8Array {
  const w = new ByteWriter(32);
  w.u16(reason).u16(0).string(message);
  return encodeFrame(FrameKinds.CLOSE, w.finish());
}

function encDeliver(sid: number, subject: string, payload: string): Uint8Array {
  const w = new ByteWriter(32);
  w.u32(sid).u32(0).u32(0).u8(RefMode.Inline).u8(RefMode.None).u16(0);
  w.string(subject).raw(new TextEncoder().encode(payload));
  return encodeFrame(FrameKinds.DELIVER, w.finish());
}

function decodeSubBody(body: Uint8Array) {
  const r = new ByteReader(body);
  const sid = r.u32();
  const subjAlias = r.u32();
  const queueAlias = r.u32();
  const subjMode = r.u8();
  const queueMode = r.u8();
  r.u8(); r.u8();
  const subjInline = subjMode === RefMode.Inline ? r.string() : undefined;
  const queueInline = queueMode === RefMode.Inline ? r.string() : undefined;
  return { sid, subjAlias, queueAlias, subjMode, queueMode, subjInline, queueInline };
}

class MockBroker {
  server!: Server;
  port = 0;
  mode: Mode = 'normal';
  conns: MockConn[] = [];
  private serverSockets = new Set<Socket>();

  async start(): Promise<void> {
    this.server = createServer((sock) => {
      sock.setNoDelay(true);
      this.serverSockets.add(sock);
      sock.on('error', () => { /* expected on abrupt client/peer teardown */ });
      sock.once('close', () => this.serverSockets.delete(sock));

      if (this.mode === 'refuse') {
        sock.destroy();
        return;
      }

      const conn: MockConn = { socket: sock, index: this.conns.length + 1, frames: [], sentHello: false };
      this.conns.push(conn);
      const reader = new FrameReader(1 << 20);

      const sendHello = (): void => {
        if (conn.sentHello || conn.socket.destroyed) return;
        conn.sentHello = true;
        conn.socket.write(HELLO);
      };

      sock.on('data', (chunk: Buffer) => {
        reader.feed(chunk);
        for (let env = reader.next(); env; env = reader.next()) {
          conn.frames.push({ kind: env.kind, body: env.body });
          if (env.kind === FrameKinds.START) {
            if (this.mode === 'normal') {
              sock.write(WELCOME);
            } else if (this.mode === 'close-auth-failed') {
              sock.end(encClose(CloseReason.AUTH_FAILED, 'bad token'));
            }
            // 'manual-hello' intentionally never welcomes until releaseManual()
          }
        }
      });

      if (this.mode === 'normal' || this.mode === 'close-auth-failed') sendHello();
      if (this.mode === 'manual-hello' && this.autoHelloInManual) sendHello();
    });
    await new Promise<void>((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(0, '127.0.0.1', () => resolve());
    });
    this.port = (this.server.address() as AddressInfo).port;
  }

  autoHelloInManual = false;

  releaseManual(): void {
    this.mode = 'normal';
    for (const c of this.conns) {
      if (!c.sentHello && !c.socket.destroyed) {
        c.sentHello = true;
        c.socket.write(HELLO);
      }
    }
  }

  dropAll(kind: 'destroy' | 'shutdown'): void {
    for (const c of this.conns) {
      if (c.socket.destroyed) continue;
      if (kind === 'shutdown') c.socket.end(encClose(CloseReason.SHUTDOWN, 'server draining'));
      else c.socket.destroy();
    }
  }

  sendDeliver(connIdx: number, sid: number, subject: string, payload: string): void {
    const c = this.conns[connIdx - 1];
    if (c && !c.socket.destroyed) c.socket.write(encDeliver(sid, subject, payload));
  }

  async stop(): Promise<void> {
    for (const s of this.serverSockets) s.destroy();
    this.conns = [];
    await new Promise<void>((resolve) => {
      if (!this.server || !this.server.listening) return resolve();
      this.server.close(() => resolve());
    });
  }
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

async function waitUntil(cond: () => boolean, what: string, ms = 5_000): Promise<void> {
  const end = Date.now() + ms;
  while (!cond()) {
    if (Date.now() >= end) throw new Error(`waitUntil timed out: ${what}`);
    await sleep(10);
  }
}

async function withBroker(fn: (b: MockBroker) => Promise<void>): Promise<void> {
  const b = new MockBroker();
  await b.start();
  try {
    await fn(b);
  } finally {
    await b.stop();
  }
}

describe('auto-reconnect + subscription replay', () => {
  it('default autoReconnect=false never redials and settles closed on transport drop', async () => {
    await withBroker(async (b) => {
      const client = await BellowsClient.connect('127.0.0.1', b.port, { connectTimeoutMs: 3_000 });
      client.subscribe('a', () => {});
      b.dropAll('destroy');
      const info = await client.closed;
      expect(info.reason).toBe(undefined);
      expect(client.state).toBe('closed');
      await sleep(200);
      expect(b.conns.length).toBe(1);
    });
  });

  it('replays active subs sid- and queue-stably, resets REG aliases to 1, and orders replay before onReconnected publishes', async () => {
    await withBroker(async (b) => {
      let reconnectedCount = 0;
      let resolveReconnected!: () => void;
      const reconnected = new Promise<void>((r) => { resolveReconnected = r; });
      const disconnects: unknown[] = [];

      const client = await BellowsClient.connect('127.0.0.1', b.port, {
        autoReconnect: true,
        reconnectBackoffMs: 25,
        reconnectMaxBackoffMs: 80,
        onReconnected: () => {
          reconnectedCount++;
          client.publish('after.reconnect', new TextEncoder().encode('from-cb'));
          resolveReconnected();
        },
      });
      client.onDisconnect((i) => disconnects.push(i));

      try {
        const s1 = client.subscribe('orders.*', () => {}, { queue: 'workers' });
        const s2 = client.subscribe('metrics.>', () => {});
        const s3 = client.subscribe('gone.soon', () => {});
        client.unsubscribe(s3.sid);

        await waitUntil(
          () => b.conns[0]!.frames.filter((f) => f.kind === FrameKinds.SUB).length === 3 &&
                b.conns[0]!.frames.some((f) => f.kind === FrameKinds.UNSUB),
          'initial 3 SUB + 1 UNSUB on conn 1',
        );

        b.dropAll('destroy');
        await Promise.race([reconnected, sleep(5_000)]);
        expect(client.state).toBe('open');
        expect(reconnectedCount).toBe(1);
        expect(disconnects.length).toBe(1);

        await waitUntil(() => b.conns.length === 2, 'second connection accepted');
        const c2 = b.conns[1]!;
        await waitUntil(
          () => c2.frames.some((f) => f.kind === FrameKinds.PUB),
          'onReconnected publish reached server on conn 2',
        );

        const regs = c2.frames.filter((f) => f.kind === FrameKinds.REG).map((f) => {
          const r = new ByteReader(f.body); return { alias: r.u32(), subject: r.string() };
        });
        expect(regs.map((r) => r.alias)).toEqual([1, 2, 3]); // fresh per-connection aliases from 1
        expect(regs[0]!.subject).toBe('orders.*');
        expect(regs[1]!.subject).toBe('metrics.>');

        const subs = c2.frames.filter((f) => f.kind === FrameKinds.SUB).map((f) => decodeSubBody(f.body));
        expect(subs.length).toBe(2); // s3 unsubscribed before drop is NOT replayed
        expect(subs[0]!.sid).toBe(s1.sid);
        expect(subs[1]!.sid).toBe(s2.sid);
        expect(subs[0]!.queueMode).toBe(RefMode.Inline);
        expect(subs[0]!.queueInline).toBe('workers');
        expect(subs[1]!.queueMode).toBe(RefMode.None);

        // REG -> SUB alias binding order: SUB s1 uses subjMode Alias (not inline) on replay
        expect(subs[0]!.subjMode).toBe(RefMode.Alias);
        expect(subs[0]!.subjAlias).toBe(1);
        expect(subs[1]!.subjAlias).toBe(2);

        // All SUB indices strictly before the onReconnected PUB index
        const firstPubIdx = c2.frames.findIndex((f) => f.kind === FrameKinds.PUB);
        for (const s of subs) void s;
        const subIndices = c2.frames.map((f, i) => (f.kind === FrameKinds.SUB ? i : -1)).filter((i) => i >= 0);
        for (const i of subIndices) expect(i < firstPubIdx).toBe(true);
      } finally {
        await client.close();
      }
    });
  });

  it('tail-unsubbed subscriptions are neither resurrected nor replayed on reconnect', async () => {
    await withBroker(async (b) => {
      let onRec!: () => void;
      const recP = new Promise<void>((r) => { onRec = r; });
      const client = await BellowsClient.connect('127.0.0.1', b.port, {
        autoReconnect: true, reconnectBackoffMs: 20, onReconnected: onRec,
      });
      try {
        let gotA = 0;
        const subA = client.subscribe('tail.a', () => { gotA++; });
        const subB = client.subscribe('tail.b', () => {});
        await waitUntil(() => b.conns[0]!.frames.filter((f) => f.kind === FrameKinds.SUB).length === 2, 'subs on server');

        // subA tail-unsub after 2 msgs and deliver both -> local cleanup
        client.unsubscribe(subA.sid, 2);
        b.sendDeliver(1, subA.sid, 'tail.a', 'one');
        b.sendDeliver(1, subA.sid, 'tail.a', 'two');
        await waitUntil(() => gotA === 2, 'subA got 2 tail deliveries');

        // subB tail-unsub with 5, deliver only 1 -> still pending at drop
        client.unsubscribe(subB.sid, 5);
        b.sendDeliver(1, subB.sid, 'tail.b', 'one');
        await sleep(30);

        b.dropAll('destroy');
        await Promise.race([recP, sleep(5_000)]);
        expect(client.state).toBe('open');
        const subsOn2 = b.conns[1]!.frames.filter((f) => f.kind === FrameKinds.SUB);
        expect(subsOn2.length).toBe(0); // neither tail-unsubbed sub replays
      } finally {
        await client.close();
      }
    });
  });

  it('publish/subscribe/request while reconnecting throw and are never queued or replayed after recovery', async () => {
    await withBroker(async (b) => {
      let onRec!: () => void;
      const recP = new Promise<void>((r) => { onRec = r; });
      const client = await BellowsClient.connect('127.0.0.1', b.port, {
        autoReconnect: true, reconnectBackoffMs: 30, onReconnected: onRec,
      });
      try {
        client.subscribe('original.sub', () => {});
        await waitUntil(() => b.conns[0]!.frames.some((f) => f.kind === FrameKinds.SUB), 'initial sub');

        b.mode = 'manual-hello';
        b.dropAll('destroy');
        await waitUntil(() => client.state === 'reconnecting', 'entered reconnecting state');

        for (const action of [
          () => client.publish('lost.topic', 'lost-payload'),
          () => client.subscribe('lost.sub', () => {}),
          () => { void client.request('lost.req', 'x').catch(() => {}); },
        ]) {
          let threw = false;
          try { action(); } catch (e) { threw = e instanceof ConnectionClosedError || e instanceof Error; }
          // For request(): assertOpen throws synchronously before returning promise, so throws true.
          expect(threw).toBe(true);
        }

        await sleep(120); // several dial attempts while broker silent in manual-hello
        b.releaseManual();
        await Promise.race([recP, sleep(5_000)]);
        expect(client.state).toBe('open');

        const lastConn = b.conns[b.conns.length - 1]!;
        await waitUntil(() => lastConn.frames.some((f) => f.kind === FrameKinds.SUB), 'replayed SUB on last conn');
        const replayedSids = lastConn.frames.filter((f) => f.kind === FrameKinds.SUB).map((f) => decodeSubBody(f.body));
        expect(replayedSids.length).toBe(1); // lost.sub not replayed

        // No PUB containing 'lost-payload' on ANY connection
        const lostPubs = b.conns.flatMap((c) => c.frames).filter((f) =>
          f.kind === FrameKinds.PUB && Buffer.from(f.body).includes('lost-payload'));
        expect(lostPubs.length).toBe(0);
      } finally {
        await client.close();
      }
    });
  });

  it('in-flight request rejects promptly on drop and its inbox SUB is never replayed', async () => {
    await withBroker(async (b) => {
      let onRec!: () => void;
      const recP = new Promise<void>((r) => { onRec = r; });
      const client = await BellowsClient.connect('127.0.0.1', b.port, {
        autoReconnect: true, reconnectBackoffMs: 20, onReconnected: onRec,
      });
      try {
        client.subscribe('keep.me', () => {});
        let reqError: unknown;
        void client.request('never.answer', 'q', 60_000).then(
          () => { reqError = new Error('unexpected success'); },
          (e: unknown) => { reqError = e; },
        );
        await waitUntil(() => b.conns[0]!.frames.filter((f) => f.kind === FrameKinds.SUB).length >= 2, 'inbox SUB on server');

        const t0 = Date.now();
        b.dropAll('destroy');
        await waitUntil(() => reqError !== undefined, 'in-flight request rejected', 2_000);
        expect(Date.now() - t0 < 2_000).toBe(true);
        expect(reqError instanceof Error).toBe(true);

        await Promise.race([recP, sleep(5_000)]);
        await waitUntil(() => b.conns.length >= 2 && b.conns[1]!.frames.some((f) => f.kind === FrameKinds.SUB),
          'replayed SUB read on broker conn 2');
        const subs2 = b.conns[1]!.frames.filter((f) => f.kind === FrameKinds.SUB).map((f) => decodeSubBody(f.body));
        expect(subs2.length).toBe(1);
        // Replay uses aliasRef (alias mode): subject resolved via this connection's REG table
        const regMap = new Map<number, string>();
        for (const f of b.conns[1]!.frames) {
          if (f.kind === FrameKinds.REG) {
            const r = new ByteReader(f.body); regMap.set(r.u32(), r.string());
          }
        }
        expect(subs2[0]!.subjMode).toBe(RefMode.Alias);
        expect(regMap.get(subs2[0]!.subjAlias)).toBe('keep.me');
      } finally {
        await client.close();
      }
    });
  });

  it('does NOT hot-retry non-retryable CLOSE(AUTH_FAILED) during reconnect', async () => {
    await withBroker(async (b) => {
      const client = await BellowsClient.connect('127.0.0.1', b.port, {
        autoReconnect: true, reconnectBackoffMs: 20, reconnectMaxBackoffMs: 50,
      });
      b.mode = 'close-auth-failed';
      b.dropAll('destroy');

      const info = await Promise.race([
        client.closed,
        sleep(5_000).then(() => null),
      ]);
      expect(info).not.toBe(null);
      expect(info!.reason).toBe(CloseReason.AUTH_FAILED);
      expect(client.state).toBe('closed');
      const connsAtClose = b.conns.length;
      await sleep(200);
      expect(b.conns.length).toBe(connsAtClose); // gave up after first AUTH_FAILED dial
    });
  });

  it('treats server CLOSE(SHUTDOWN) as retryable when autoReconnect is true', async () => {
    await withBroker(async (b) => {
      let onRec!: () => void;
      const recP = new Promise<void>((r) => { onRec = r; });
      const client = await BellowsClient.connect('127.0.0.1', b.port, {
        autoReconnect: true, reconnectBackoffMs: 20, onReconnected: onRec,
      });
      try {
        client.subscribe('after.shutdown', () => {});
        b.dropAll('shutdown');
        await Promise.race([recP, sleep(5_000)]);
        expect(client.state).toBe('open');
        expect(b.conns.length).toBe(2);
      } finally {
        await client.close();
      }
    });
  });

  it('honours reconnectAttempts cap and settles closed on exhaustion', async () => {
    await withBroker(async (b) => {
      const attempts: number[] = [];
      const client = await BellowsClient.connect('127.0.0.1', b.port, {
        autoReconnect: true, reconnectAttempts: 3, reconnectBackoffMs: 20, reconnectMaxBackoffMs: 40,
        onReconnecting: (info) => { attempts.push(info.attempt); },
      });
      b.mode = 'refuse';
      b.dropAll('destroy');
      const info = await Promise.race([
        client.closed,
        sleep(5_000).then(() => null),
      ]);
      expect(info).not.toBe(null);
      expect(client.state).toBe('closed');
      expect(attempts).toEqual([1, 2, 3]);
    });
  });

  it('close() during reconnect backoff cancels retry loop immediately', async () => {
    await withBroker(async (b) => {
      const attempts: number[] = [];
      const client = await BellowsClient.connect('127.0.0.1', b.port, {
        autoReconnect: true, reconnectBackoffMs: 3_000, reconnectMaxBackoffMs: 5_000,
        onReconnecting: (info) => { attempts.push(info.attempt); },
      });
      b.mode = 'manual-hello';
      b.dropAll('destroy');
      await waitUntil(() => attempts.length === 1 && client.state === 'reconnecting', 'first backoff scheduled');

      const t0 = Date.now();
      await client.close();
      expect(Date.now() - t0 < 300).toBe(true);
      expect(client.state).toBe('closed');
      const info = await client.closed;
      expect(info.reason).toBe(0);
      await sleep(150);
      expect(attempts.length).toBe(1); // no further attempts fired after close
    });
  });

  it('ignores stale socket error/close events from a dead prior session after reconnect', async () => {
    await withBroker(async (b) => {
      let onRec!: () => void;
      const recP = new Promise<void>((r) => { onRec = r; });
      const client = await BellowsClient.connect('127.0.0.1', b.port, {
        autoReconnect: true, reconnectBackoffMs: 20, onReconnected: onRec,
      });
      try {
        const oldSock = (client as unknown as { socket?: { emit(ev: string, ...a: unknown[]): boolean } }).socket;
        expect(oldSock).toBeTruthy();
        b.dropAll('destroy');
        await Promise.race([recP, sleep(5_000)]);
        expect(client.state).toBe('open');

        // Fire synthetic late error/close on the OLD socket object — must not throw and must not touch new link
        expect(() => oldSock!.emit('error', new Error('stale EPIPE'))).not.toThrow();
        oldSock!.emit('close');
        expect(client.state).toBe('open');
        expect(() => client.publish('still.alive', 'ok')).not.toThrow();
      } finally {
        await client.close();
      }
    });
  });

  it('early transport error before open() resolves rejects cleanly with ZERO unhandledRejection events', async () => {
    // Reproduces CI live-ws failure mode: socket emits ECONNREFUSED and rejects open() after a short delay,
    // while client onError already rejected the handshake deferred during that window.
    const unhandled: unknown[] = [];
    const proc = process as unknown as {
      on(ev: string, fn: (e: unknown) => void): void;
      off(ev: string, fn: (e: unknown) => void): void;
    };
    const onU = (e: unknown): void => { unhandled.push(e); };
    proc.on('unhandledRejection', onU);
    try {
      let rejectedErr: unknown = null;
      const factory = (handlers: import('../src/transport.js').TransportHandlers) => ({
        open: () =>
          new Promise<void>((_resolve, reject) => {
            // Error arrives at 5 ms (client rejects dial/handshake waiter early) and open() rejects at 25 ms.
            setTimeout(() => handlers.onError(new Error('connect ECONNREFUSED 127.0.0.1:1')), 5);
            setTimeout(() => reject(new Error('connect ECONNREFUSED 127.0.0.1:1')), 25);
          }),
        write() {},
        close() {},
        abort() {},
      });

      const p = BellowsClient.connect('127.0.0.1', 1, {
        transportFactory: factory,
        autoReconnect: true, // background reconnects amplify the race window
        connectTimeoutMs: 500,
      });
      p.catch((e: unknown) => { rejectedErr = e; });
      await sleep(150);
      expect(rejectedErr).toBeTruthy();
      expect(unhandled.length).toBe(0);
    } finally {
      proc.off('unhandledRejection', onU);
    }
  });

  it('sends UNSUB(sid, 0) on request timeout so server inbox sub does not linger', async () => {
    await withBroker(async (b) => {
      const client = await BellowsClient.connect('127.0.0.1', b.port);
      try {
        let timedOut = false;
        void client.request('never.replies', 'x', 80).then(
          () => {},
          (e: unknown) => { if (e instanceof RequestTimeoutError) timedOut = true; },
        );
        await waitUntil(() => timedOut, 'request timed out', 2_000);
        await waitUntil(() => {
          const frames = b.conns[0]!.frames;
          return frames.some((f) => {
            if (f.kind !== FrameKinds.UNSUB) return false;
            const r = new ByteReader(f.body);
            const sid = r.u32();
            const max = r.u32();
            return max === 0 && sid >= 1;
          });
        }, 'UNSUB cleanup frame arrived on broker');
      } finally {
        await client.close();
      }
    });
  });
});
