/**
 * WebSocket transport & browser-entry client tests over an in-memory fake WebSocketLike —
 * offline, deterministic, runs under BOTH Vitest (`npm test`) and `bun test` (no vi.* APIs).
 */
import { describe, expect, it } from 'vitest';
import { BellowsClient } from '../src/browser.js';
import { ProtocolViolationError } from '../src/errors.js';
import { FrameReader, encodeFrame } from '../src/wire/frame.js';
import { encodePingBody } from '../src/wire/frames.js';
import { ByteReader, ByteWriter } from '../src/wire/io.js';
import { FrameKinds, RefMode } from '../src/wire/constants.js';

function makeGoldenHello(): Uint8Array {
  const body = new ByteWriter(32)
    .u8(1).u8(3).u32(0).u32(1 << 20).u32(5000).u16(1000).string('bellows-golden-01');
  return encodeFrame(FrameKinds.HELLO, body.finish());
}
function makeGoldenWelcome(): Uint8Array {
  const body = new ByteWriter(32)
    .u32(0).u32(65536).u64(0xdeadbeefcafebaben).u64(123456789n).string('bellows-golden-01');
  return encodeFrame(FrameKinds.WELCOME, body.finish());
}
const GOLD = { hello: makeGoldenHello(), welcome: makeGoldenWelcome() };

class FakeWs {
  binaryType = '';
  readyState = 0;
  protocol = '';
  onopen: ((ev?: unknown) => void) | null = null;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  onclose: ((ev: { code?: number; reason?: string }) => void) | null = null;
  onerror: ((ev?: unknown) => void) | null = null;

  sent: Uint8Array[] = [];
  closeCalls: Array<{ code?: number; reason?: string }> = [];

  constructor(
    public readonly url: string,
    public readonly protocols: string | string[] | undefined,
  ) {}

  open(): void {
    this.readyState = 1;
    this.protocol = Array.isArray(this.protocols) ? (this.protocols[0] ?? '') : (this.protocols ?? '');
    this.onopen?.();
  }

  send(data: Uint8Array): void {
    if (this.readyState !== 1) throw new Error('send on closed FakeWs');
    const copy = new Uint8Array(data.length);
    copy.set(data);
    this.sent.push(copy);
  }

  pushMessage(bytes: Uint8Array): void {
    const ab = new Uint8Array(bytes.length);
    ab.set(bytes);
    this.onmessage?.({ data: ab.buffer });
  }

  pushText(text: string): void {
    this.onmessage?.({ data: text });
  }

  close(code = 1000, reason = ''): void {
    this.closeCalls.push({ code, reason });
    if (this.readyState === 3) return;
    this.readyState = 3;
    this.onclose?.({ code, reason });
  }
}

function buildDeliver(
  sid: number,
  opts: { subjectAlias?: number; subjectInline?: string; replyInline?: string; payload: string },
): Uint8Array {
  const w = new ByteWriter(64);
  const subjMode = opts.subjectInline !== undefined ? RefMode.Inline : RefMode.Alias;
  const repMode = opts.replyInline !== undefined ? RefMode.Inline : RefMode.None;
  w.u32(sid).u32(opts.subjectAlias ?? 0).u32(0);
  w.u8(subjMode).u8(repMode).u16(0);
  if (opts.subjectInline !== undefined) w.string(opts.subjectInline);
  if (opts.replyInline !== undefined) w.string(opts.replyInline);
  w.raw(new TextEncoder().encode(opts.payload));
  return encodeFrame(FrameKinds.DELIVER, w.finish());
}

async function startClient(
  url: string,
  options: Record<string, unknown> = {},
  helloOverride?: Uint8Array,
) {
  const sockets: FakeWs[] = [];
  const factory = (u: string, protocols?: string | string[]): FakeWs => {
    const ws = new FakeWs(u, protocols);
    const reader = new FrameReader(1 << 20);
    const rawSend = ws.send.bind(ws);
    ws.send = (data: Uint8Array) => {
      rawSend(data);
      reader.feed(data);
      for (let env = reader.next(); env; env = reader.next()) {
        if (env.kind === FrameKinds.START) {
          // Reply on microtask so client onFrame loop isn't reentered mid-feed
          queueMicrotask(() => { if (ws.readyState === 1) ws.pushMessage(GOLD.welcome); });
        }
      }
    };
    sockets.push(ws);
    return ws;
  };

  const p = BellowsClient.connect(url, { ...options, webSocketFactory: factory } as never);
  await new Promise((r) => setTimeout(r, 1));
  sockets[0]!.open();
  sockets[0]!.pushMessage(helloOverride ?? GOLD.hello);
  const client = await p;
  return { client, ws: sockets[0]!, sockets };
}

function clientFrames(ws: FakeWs) {
  const r = new FrameReader(1 << 20);
  const out: Array<{ kind: number; body: ByteReader }> = [];
  for (const c of ws.sent) {
    r.feed(c);
    for (let env = r.next(); env; env = r.next()) {
      out.push({ kind: env.kind, body: new ByteReader(env.body) });
    }
  }
  return out;
}

describe('WebSocketTransport + browser entry client', () => {
  it('sets binaryType=arraybuffer, offers bwp subprotocol by default, normalizes bare ws origin to /bwp', async () => {
    const { client, ws } = await startClient('ws://fake.local:4225');
    expect(ws.binaryType).toBe('arraybuffer');
    expect(ws.protocols).toEqual(['bwp']);
    expect(ws.url).toBe('ws://fake.local:4225/bwp');
    expect(client.state).toBe('open');
    await client.close();
  });

  it('preserves explicit WebSocket URL path verbatim', async () => {
    const urls: string[] = [];
    const factory = (u: string) => { urls.push(u); return new FakeWs(u, undefined); };
    await expect(
      BellowsClient.connect('ws://fake.local:4225/custom', { webSocketFactory: factory, connectTimeoutMs: 30 }),
    ).rejects.toBeTruthy();
    expect(urls[0]).toBe('ws://fake.local:4225/custom');
  });

  it('resolves relative browser URLs like /bwp against location (https -> wss)', async () => {
    const g = globalThis as unknown as { location?: { href: string; protocol: string } };
    const prev = g.location;
    g.location = { href: 'https://draw.example:8443/board?session=x', protocol: 'https:' };
    let seenUrl = '';
    const factory = (u: string) => { seenUrl = u; return new FakeWs(u, undefined); };
    try {
      await expect(
        BellowsClient.connect('/bwp', { webSocketFactory: factory, connectTimeoutMs: 30 }),
      ).rejects.toBeTruthy();
      expect(seenUrl).toBe('wss://draw.example:8443/bwp');
    } finally {
      if (prev === undefined) delete g.location;
      else g.location = prev;
    }
  });

  it('pub/sub works with fragmented and coalesced BWP frames across WS messages', async () => {
    const { client, ws } = await startClient('ws://fake.local:4225/bwp');
    const got: Array<{ subject: string; replyTo?: string; text: string }> = [];
    const sub = client.subscribe('orders.*', (m) => {
      got.push({ subject: m.subject, replyTo: m.replyTo, text: new TextDecoder().decode(m.payload) });
    });

    await new Promise((r) => setTimeout(r, 0)); // allow microtask WS batch flush
    const kindsBeforeServer = clientFrames(ws).map((f) => f.kind);
    expect(kindsBeforeServer).toEqual([FrameKinds.START, FrameKinds.REG, FrameKinds.SUB]);

    const regFrame = encodeFrame(FrameKinds.REG, new ByteWriter(16).u32(42).string('orders.eu').finish());
    const delFrame = buildDeliver(sub.sid, { subjectAlias: 42, replyInline: 'inbox.x', payload: 'hello-ws' });
    const combined = new Uint8Array(regFrame.length + delFrame.length);
    combined.set(regFrame, 0);
    combined.set(delFrame, regFrame.length);

    // Split at awkward byte boundaries across 3 WS messages -> BWP byte-stream reassembly handles it
    ws.pushMessage(combined.subarray(0, 3));
    ws.pushMessage(combined.subarray(3, combined.length - 4));
    ws.pushMessage(combined.subarray(combined.length - 4));
    // Another delivery coalesced in one WS message
    ws.pushMessage(buildDeliver(sub.sid, { subjectInline: 'orders.us', payload: 'inline-two' }));

    for (let i = 0; i < 20 && got.length < 2; i++) await new Promise((r) => setTimeout(r, 5));
    expect(got.length).toBe(2);
    expect(got[0]!.subject).toBe('orders.eu');
    expect(got[0]!.replyTo).toBe('inbox.x');
    expect(got[0]!.text).toBe('hello-ws');
    expect(got[1]!.subject).toBe('orders.us');
    expect(got[1]!.text).toBe('inline-two');
    await client.close();
  });

  it('request/reply over WS settles via inbox sid and enforces maxPayload before emitting', async () => {
    const { client, ws } = await startClient('ws://fake.local:4225/bwp');
    const pending = client.request('svc.double', new TextEncoder().encode('q'), 2_000);
    await new Promise((r) => setTimeout(r, 5));
    const subs = clientFrames(ws).filter((f) => f.kind === FrameKinds.SUB);
    const inboxSid = subs[subs.length - 1]!.body.u32();
    ws.pushMessage(buildDeliver(inboxSid, { subjectInline: 'svc.double', payload: 'answer-42' }));
    const ans = await pending;
    expect(new TextDecoder().decode(ans.payload)).toBe('answer-42');

    // Request oversized payload: rejects synchronously before emitting SUB/PUB
    await new Promise((r) => setTimeout(r, 0)); // flush reply UNSUB before counting
    const countBefore = ws.sent.length;
    expect(() => client.request('big', new Uint8Array(2 * 1024 * 1024))).toThrow(ProtocolViolationError);
    expect(ws.sent.length).toBe(countBefore);
    await client.close();
  });

  it('answers server PING with exact opaque PONG and refuses text WS frames cleanly', async () => {
    const { client, ws } = await startClient('ws://fake.local:4225/bwp');
    ws.pushMessage(encodeFrame(FrameKinds.PING, encodePingBody(0x0123456789abcdefn)));
    await new Promise((r) => setTimeout(r, 0)); // allow microtask WS batch flush
    const pongs = clientFrames(ws).filter((f) => f.kind === FrameKinds.PONG);
    expect(pongs.length).toBe(1);
    expect(pongs[0]!.body.u64()).toBe(0x0123456789abcdefn);

    ws.pushText('{"not":"bwp"}');
    expect(client.state).toBe('closed');
    expect(() => client.publish('x')).toThrow();
  });

  it('isolates throwing and rejecting user handlers without closing link or unhandled rejections', async () => {
    const errors: unknown[] = [];
    let goodCount = 0;
    const unhandled: unknown[] = [];
    const proc = process as unknown as {
      on(ev: string, fn: (e: unknown) => void): void;
      off(ev: string, fn: (e: unknown) => void): void;
    };
    const onUnhandled = (e: unknown): void => { unhandled.push(e); };
    proc.on('unhandledRejection', onUnhandled);
    try {
      const { client, ws } = await startClient('ws://fake.local:4225/bwp', {
        onHandlerError: (e: unknown) => { errors.push(e); },
      });
      client.subscribe('a', () => { throw new Error('sync boom'); });
      client.subscribe('b', async () => { throw new Error('async boom'); });
      client.subscribe('c', () => { goodCount++; });

      ws.pushMessage(buildDeliver(1, { subjectInline: 'a', payload: '1' }));
      ws.pushMessage(buildDeliver(2, { subjectInline: 'b', payload: '2' }));
      ws.pushMessage(buildDeliver(3, { subjectInline: 'c', payload: '3' }));
      await new Promise((r) => setTimeout(r, 30));

      expect(errors.length).toBe(2);
      expect(goodCount).toBe(1);
      expect(client.state).toBe('open');
      expect(unhandled.length).toBe(0);
      await client.close();
    } finally {
      proc.off('unhandledRejection', onUnhandled);
    }
  });

  it('sends BWP CLOSE before WS close on voluntary close()', async () => {
    const { client, ws } = await startClient('ws://fake.local:4225/bwp');
    await client.close('bye');
    expect(client.state).toBe('closed');
    const frames = clientFrames(ws);
    expect(frames[frames.length - 1]!.kind).toBe(FrameKinds.CLOSE);
    expect(ws.closeCalls.length).toBeGreaterThan(0);
  });
});
