/**
 * Client-side dead-server detection (§7 PONG-latency rule) tests over an in-memory
 * loopback Transport pair. Server responses run on a server-side timer pump (never
 * reentrant inside client write). Runs identically under Vitest and Bun (no vi.* APIs).
 */
import { describe, expect, it } from 'vitest';
import { BellowsClient } from '../src/client-core.js';
import { encodeFrame, FrameReader } from '../src/wire/frame.js';
import { encodePingBody } from '../src/wire/frames.js';
import { ByteWriter } from '../src/wire/io.js';
import { FrameKinds, RefMode } from '../src/wire/constants.js';
import type { Transport, TransportFactory, TransportHandlers } from '../src/transport.js';

function makeHello(pingIntervalMs: number, pingMax = 3): Uint8Array {
  const body = new ByteWriter(32)
    .u8(1).u8(pingMax).u32(0).u32(1 << 20).u32(pingIntervalMs).u16(1000).string('hb-mock');
  return encodeFrame(FrameKinds.HELLO, body.finish());
}

function makeWelcome(): Uint8Array {
  const body = new ByteWriter(32)
    .u32(0).u32(65536).u64(123n).u64(456n).string('hb-mock');
  return encodeFrame(FrameKinds.WELCOME, body.finish());
}

interface LoggedFrame {
  conn: number;
  kind: number;
  body: Uint8Array;
}

class LoopServer {
  handlers: TransportHandlers | null = null;
  private rx = new FrameReader(1 << 20);
  private pending: Array<{ kind: number; body: Uint8Array }> = [];
  private pumpTimer: ReturnType<typeof setInterval>;
  history: LoggedFrame[] = [];
  conn = 0;
  respondToPing = true;
  autoHandshake = true;
  onConnectHook?: (conn: number) => void;

  constructor() {
    this.pumpTimer = setInterval(() => this.pump(), 3);
  }

  onNewConnection(handlers: TransportHandlers): void {
    this.conn++;
    this.handlers = handlers;
    this.rx = new FrameReader(1 << 20);
    this.pending = [];
    const c = this.conn;
    this.onConnectHook?.(c);
    queueMicrotask(() => {
      if (this.conn === c) handlers.onData(makeHello(helloIv, helloPingMax));
    });
  }

  feedClient(bytes: Uint8Array, conn: number): void {
    this.rx.feed(bytes);
    for (let env = this.rx.next(); env; env = this.rx.next()) {
      this.history.push({ conn, kind: env.kind, body: env.body });
      if (conn === this.conn) this.pending.push({ kind: env.kind, body: env.body });
    }
  }

  pump(): void {
    const batch = this.pending;
    this.pending = [];
    const h = this.handlers;
    if (!h) return;
    for (const f of batch) {
      if (f.kind === FrameKinds.START && this.autoHandshake) {
        h.onData(makeWelcome());
      } else if (f.kind === FrameKinds.PING && this.respondToPing) {
        h.onData(encodeFrame(FrameKinds.PONG, f.body));
      }
    }
  }

  /** Server-initiated frame to client on current link. */
  pushToClient(frame: Uint8Array): void {
    this.handlers?.onData(frame);
  }

  deliver(sid: number, subject: string, payload: string): void {
    const w = new ByteWriter(32);
    w.u32(sid).u32(0).u32(0).u8(RefMode.Inline).u8(RefMode.None).u16(0);
    w.string(subject).raw(new TextEncoder().encode(payload));
    this.handlers?.onData(encodeFrame(FrameKinds.DELIVER, w.finish()));
  }

  stop(): void {
    clearInterval(this.pumpTimer);
  }
}

let helloIv = 5_000;
let helloPingMax = 3;

function makeFactory(srv: LoopServer): TransportFactory {
  return (handlers: TransportHandlers): Transport => {
    let closed = false;
    let myConn = 0;
    return {
      async open() {
        myConn = srv.conn + 1;
        srv.onNewConnection({
          onData: (c) => { if (!closed && myConn === srv.conn) handlers.onData(c); },
          onClose: (i) => { if (!closed) handlers.onClose(i); },
          onError: (e, p) => { if (!closed) handlers.onError(e, p); },
        });
      },
      write(bytes: Uint8Array) {
        if (closed) throw new Error('link closed');
        srv.feedClient(bytes, myConn);
      },
      close() {
        if (closed) return;
        closed = true;
        handlers.onClose({ message: 'client closed transport' });
      },
      abort() {
        closed = true;
        handlers.onClose({ message: 'client aborted transport' });
      },
    };
  };
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

async function waitUntil(cond: () => boolean, ms = 3_000): Promise<boolean> {
  const end = Date.now() + ms;
  while (!cond()) {
    if (Date.now() >= end) return cond();
    await sleep(10);
  }
  return cond();
}

describe('client-side dead-server detection (§7)', () => {
  it('replies to server-initiated PING with exact opaque PONG', async () => {
    helloIv = 5_000; helloPingMax = 3;
    const srv = new LoopServer();
    const client = await BellowsClient.connect('ws://mock/bwp', { transportFactory: makeFactory(srv) });
    try {
      srv.pushToClient(encodeFrame(FrameKinds.PING, encodePingBody(0x1122334455667788n)));
      const ok = await waitUntil(() => srv.history.some((f) => f.kind === FrameKinds.PONG));
      expect(ok).toBe(true);
      const pong = srv.history.find((f) => f.kind === FrameKinds.PONG)!;
      expect(new DataView(pong.body.buffer, pong.body.byteOffset, pong.body.byteLength).getBigUint64(0, true)).toBe(0x1122334455667788n);
      expect(client.state).toBe('open');
    } finally {
      await client.close();
      srv.stop();
    }
  });

  it('stays open past many heartbeat budgets when server answers PONGs', async () => {
    helloIv = 80; helloPingMax = 2; // budget 160 ms
    const srv = new LoopServer();
    const client = await BellowsClient.connect('ws://mock/bwp', { transportFactory: makeFactory(srv) });
    try {
      await sleep(600); // ~4x budget
      expect(client.state).toBe('open');
      const pings = srv.history.filter((f) => f.kind === FrameKinds.PING).length;
      expect(pings >= 3).toBe(true);
    } finally {
      await client.close();
      srv.stop();
    }
  });

  it('detects silent dead server (socket stays open, PONGs stop) and closes with HEARTBEAT_MISSED (10) + sends CLOSE(10)', async () => {
    helloIv = 80; helloPingMax = 2;
    const srv = new LoopServer();
    srv.respondToPing = false;
    const client = await BellowsClient.connect('ws://mock/bwp', { transportFactory: makeFactory(srv) });
    try {
      const info = await Promise.race([
        client.closed,
        sleep(3_000).then(() => null),
      ]);
      expect(info).not.toBe(null);
      expect(info!.reason).toBe(10);
      expect(info!.reasonName).toBe('HEARTBEAT_MISSED');
      expect(client.state).toBe('closed');
      expect(srv.history.some((f) => f.kind === FrameKinds.CLOSE)).toBe(true);
    } finally {
      await client.close();
      srv.stop();
    }
  });

  it('heartbeat timeout triggers autoReconnect, replays SUB with same sid, and delivery works again', async () => {
    helloIv = 100; helloPingMax = 2; // budget 200 ms
    const srv = new LoopServer();
    const reconnected = new Promise<void>((resolve) => {
      reconnectedResolve = resolve;
    });
    var reconnectedResolve!: () => void;

    let delivered = 0;
    const client = await BellowsClient.connect('ws://mock/bwp', {
      transportFactory: makeFactory(srv),
      autoReconnect: true,
      reconnectBackoffMs: 25,
      reconnectMaxBackoffMs: 100,
      onReconnected: () => reconnectedResolve(),
    });
    try {
      const sub = client.subscribe('hb.topic', () => { delivered++; });
      srv.deliver(sub.sid, 'hb.topic', 'first');
      await waitUntil(() => delivered === 1);
      expect(delivered).toBe(1);

      // Freeze PONG responses on connection 1; when connection 2 opens restore PONG replies.
      srv.respondToPing = false;
      srv.onConnectHook = (conn) => {
        if (conn >= 2) srv.respondToPing = true;
      };

      await Promise.race([reconnected, sleep(5_000)]);
      expect(client.state).toBe('open');

      // Connection 2 must have replayed SUB for same sid
      const subsOn2 = srv.history.filter((f) => f.conn >= 2 && f.kind === FrameKinds.SUB);
      expect(subsOn2.length).toBe(1);
      const sidOn2 = new DataView(subsOn2[0]!.body.buffer, subsOn2[0]!.body.byteOffset, subsOn2[0]!.body.byteLength).getUint32(0, true);
      expect(sidOn2).toBe(sub.sid);

      // Verify live delivery on reconnected session works
      srv.deliver(sub.sid, 'hb.topic', 'second');
      await waitUntil(() => delivered === 2);
      expect(delivered).toBe(2);
    } finally {
      await client.close();
      srv.stop();
    }
  });

  it('heartbeat:false and pingIntervalMs=0 disable timer PINGs', async () => {
    helloIv = 50; helloPingMax = 2;
    const srv1 = new LoopServer();
    const c1 = await BellowsClient.connect('ws://mock/bwp', { transportFactory: makeFactory(srv1), heartbeat: false });
    try {
      await sleep(250);
      expect(srv1.history.filter((f) => f.kind === FrameKinds.PING).length).toBe(0);
      expect(c1.state).toBe('open');
    } finally {
      await c1.close();
      srv1.stop();
    }

    helloIv = 0; helloPingMax = 3;
    const srv2 = new LoopServer();
    const c2 = await BellowsClient.connect('ws://mock/bwp', { transportFactory: makeFactory(srv2) });
    try {
      await sleep(200);
      expect(srv2.history.filter((f) => f.kind === FrameKinds.PING).length).toBe(0);
      expect(c2.state).toBe('open');
    } finally {
      await c2.close();
      srv2.stop();
    }
  });

  it('manual client.ping() resolves on echoed PONG', async () => {
    helloIv = 5_000; helloPingMax = 3;
    const srv = new LoopServer();
    const client = await BellowsClient.connect('ws://mock/bwp', { transportFactory: makeFactory(srv) });
    try {
      await client.ping(1_000);
      expect(client.state).toBe('open');
    } finally {
      await client.close();
      srv.stop();
    }
  });
});
