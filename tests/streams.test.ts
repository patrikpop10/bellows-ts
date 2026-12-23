/**
 * bellows-ts/streams unit tests: DataView wire codecs matching the C# ControlWire layouts,
 * StreamsClient JSON/binary control methods over a fake BellowsClient, push envelope auto-ack/nack
 * (`Promise.resolve(handler(...)).then(ack, nack)`), push subscribe replay-safe normal subscribe,
 * and pull consume auto-ack piggybacking. No live broker needed (tests-live/streams.live.ts is the
 * real bell + bstreams gate).
 */
import { describe, expect, it } from 'vitest';
import {
  StreamsApiError,
  StreamsClient,
  StreamsCodecError,
  decodeFetchReply,
  decodePubReply,
  decodePushEnvelope,
  encodeAckRequest,
  encodeFetchRequest,
  encodePubRequest,
} from '../src/streams.js';
import type { PushEnvelope } from '../src/streams.js';
import type { BellowsClient, BellowsMessage, Subscription } from '../src/index.js';

const enc = new TextEncoder();
const dec = new TextDecoder();

class ReplyBuilder {
  private buf = new Uint8Array(128);
  private view = new DataView(this.buf.buffer);
  private pos = 0;
  private ensure(n: number) {
    if (this.pos + n <= this.buf.length) return;
    const next = new Uint8Array(Math.max(this.buf.length * 2, this.pos + n));
    next.set(this.buf.subarray(0, this.pos));
    this.buf = next;
    this.view = new DataView(this.buf.buffer);
  }
  u8(v: number) { this.ensure(1); this.buf[this.pos++] = v & 0xff; return this; }
  u16(v: number) { this.ensure(2); this.view.setUint16(this.pos, v, true); this.pos += 2; return this; }
  u32(v: number) { this.ensure(4); this.view.setUint32(this.pos, v >>> 0, true); this.pos += 4; return this; }
  u64(v: bigint) { this.ensure(8); this.view.setBigUint64(this.pos, BigInt.asUintN(64, v), true); this.pos += 8; return this; }
  i64(v: bigint) { this.ensure(8); this.view.setBigInt64(this.pos, BigInt.asIntN(64, v), true); this.pos += 8; return this; }
  raw(b: Uint8Array) { this.ensure(b.length); this.buf.set(b, this.pos); this.pos += b.length; return this; }
  lenStr(s: string) { const b = enc.encode(s); this.u32(b.length); return this.raw(b); }
  done() { return this.buf.slice(0, this.pos); }
}

function pubReply(opts: { ok?: boolean; seq?: bigint; synced?: boolean; dedup?: boolean; error?: string; requestId?: bigint } = {}) {
  const err = opts.error ? enc.encode(opts.error) : new Uint8Array(0);
  return new ReplyBuilder()
    .u8(1).u8(opts.ok === false ? 0 : 1)
    .u8((opts.synced ? 1 : 0) | (opts.dedup ? 2 : 0)).u8(0)
    .u64(opts.requestId ?? 1n).u64(opts.seq ?? 1n).u32(err.length).raw(err).done();
}

function fetchReply(opts: {
  ok?: boolean;
  redelivered?: boolean;
  more?: boolean;
  requestId?: bigint;
  ackSeq?: bigint;
  leaseFrom?: bigint;
  leaseTo?: bigint;
  deadline?: bigint;
  skipped?: bigint;
  error?: string;
  records?: Array<{ seq: bigint; ts?: bigint; subject: string; replyTo?: string; payload?: Uint8Array; flags?: number; redelivered?: boolean }>;
} = {}) {
  const err = opts.error ? enc.encode(opts.error) : new Uint8Array(0);
  const records = opts.records ?? [];
  const b = new ReplyBuilder()
    .u8(1).u8(opts.ok === false ? 0 : 1)
    .u8((opts.redelivered ? 1 : 0) | (opts.more ? 2 : 0)).u8(0)
    .u64(opts.requestId ?? 1n).u32(err.length).u32(records.length)
    .u64(opts.ackSeq ?? 0n).u64(opts.leaseFrom ?? 0n).u64(opts.leaseTo ?? 0n)
    .i64(opts.deadline ?? 0n).u64(opts.skipped ?? 0n).u32(0).raw(err);
  for (const r of records) {
    const subject = enc.encode(r.subject);
    const replyTo = r.replyTo ? enc.encode(r.replyTo) : new Uint8Array(0);
    const payload = r.payload ?? new Uint8Array(0);
    b.u64(r.seq).i64(r.ts ?? 0n).u32(subject.length).u32(replyTo.length).u32(payload.length)
      .u32(r.flags ?? 0).u32(r.redelivered ? 1 : 0).raw(subject).raw(replyTo).raw(payload);
  }
  return b.done();
}

function pushEnvelopeBytes(env: PushEnvelope): Uint8Array {
  const stream = enc.encode(env.stream);
  const consumer = enc.encode(env.consumer);
  const subject = enc.encode(env.subject);
  const reply = env.replyTo ? enc.encode(env.replyTo) : new Uint8Array(0);
  return new ReplyBuilder()
    .u8(1).u8(env.redelivered ? 1 : 0).u16(0)
    .u64(env.seq).i64(env.timestampUnixMs).u32(env.attempts).u32(env.recordFlags)
    .u32(stream.length).u32(consumer.length).u32(subject.length).u32(reply.length).u32(env.payload.length)
    .raw(stream).raw(consumer).raw(subject).raw(reply).raw(env.payload).done();
}

class FakeClient {
  requests: Array<{ subject: string; payload: Uint8Array; timeoutMs?: number }> = [];
  publishes: Array<{ subject: string; payload: Uint8Array; replyTo?: string }> = [];
  subs = new Map<number, { subject: string; handler: (m: BellowsMessage) => void | Promise<void> }>();
  nextSid = 1;
  responder: (subject: string, payload: Uint8Array) => Uint8Array | string | Record<string, unknown>;
  constructor(responder: FakeClient['responder']) {
    this.responder = responder;
  }
  async request(subject: string, payload: Uint8Array = new Uint8Array(0), timeoutMs?: number): Promise<BellowsMessage> {
    this.requests.push({ subject, payload, timeoutMs });
    const r = this.responder(subject, payload);
    const bytes = typeof r === 'string' ? enc.encode(r) : r instanceof Uint8Array ? r : enc.encode(JSON.stringify(r));
    return { sid: 1, subject, payload: bytes };
  }
  publish(subject: string, payload: Uint8Array = new Uint8Array(0), replyTo?: string): void {
    this.publishes.push({ subject, payload, replyTo });
  }
  subscribe(subject: string, handler: (m: BellowsMessage) => void | Promise<void>): Subscription {
    const sid = this.nextSid++;
    this.subs.set(sid, { subject, handler });
    return { sid, subject, unsubscribe: () => { this.subs.delete(sid); } };
  }
  asClient(): BellowsClient {
    return this as unknown as BellowsClient;
  }
}

const tick = () => new Promise((r) => setTimeout(r, 0));

describe('streams binary codecs', () => {
  it('encode/decode PUB and FETCH frames match the C# ControlWire byte layouts', () => {
    const pub = encodePubRequest({
      token: 'tok',
      sync: true,
      requestId: 0x1122334455667788n,
      msgId: 99n,
      stream: 'DRAW',
      subject: 'draw.s.events',
      replyTo: '_INBOX.x',
      payload: new Uint8Array([1, 2, 3, 4]),
    });
    // token prefix (2+3) + 36 fixed + stream(4)+subject(14)+reply(9)+payload(4)
    expect(pub.length).toBe(2 + 3 + 36 + 4 + 13 + 8 + 4);
    const view = new DataView(pub.buffer, pub.byteOffset, pub.byteLength);
    expect(view.getUint16(0, true)).toBe(3); // tokenLen
    expect(dec.decode(pub.subarray(2, 5))).toBe('tok');
    expect(pub[5]).toBe(1); // version
    expect(pub[6]).toBe(1); // sync flag
    expect(view.getBigUint64(9, true)).toBe(0x1122334455667788n); // requestId (token 5 + 4)
    expect(view.getBigUint64(17, true)).toBe(99n); // msgId

    const req = encodeFetchRequest({
      token: 'tok',
      requestId: 55n,
      stream: 'S',
      consumer: 'C',
      maxMessages: 12,
      ackSeq: 34n,
      nack: true,
      expiresMs: 250,
    });
    expect(req.length).toBe(2 + 3 + 36 + 1 + 1);
    const fv = new DataView(req.buffer, req.byteOffset, req.byteLength);
    expect(req[5]).toBe(1);
    expect(req[6]).toBe(3); // hasAckSeq | nack
    expect(fv.getBigUint64(9, true)).toBe(55n);
    expect(fv.getUint32(25, true)).toBe(12); // maxMessages
    expect(fv.getBigUint64(29, true)).toBe(34n); // ackSeq
  });

  it('decodes PUB/FETCH replies and PushEnvelope via DataView, rejecting truncation/trailing bytes', () => {
    const pub = pubReply({ ok: true, seq: 42n, synced: true, dedup: true, requestId: 7n });
    const pr = decodePubReply(pub);
    expect(pr).toMatchObject({ ok: true, seq: 42n, synced: true, deduplicated: true, requestId: 7n });
    expect(() => decodePubReply(pub.subarray(0, pub.length - 1))).toThrow(StreamsCodecError);

    const frBytes = fetchReply({
      redelivered: true,
      more: true,
      requestId: 8n,
      ackSeq: 10n,
      leaseFrom: 11n,
      leaseTo: 12n,
      deadline: 123456n,
      skipped: 2n,
      records: [
        { seq: 11n, ts: 999n, subject: 'a.b', replyTo: '_INBOX.r', payload: new Uint8Array([9, 8]), flags: 1, redelivered: true },
      ],
    });
    const fr = decodeFetchReply(frBytes);
    expect(fr).toMatchObject({ ok: true, redelivered: true, more: true, requestId: 8n, ackSeq: 10n, leaseFrom: 11n, leaseTo: 12n, leaseDeadlineUnixMs: 123456n, skipped: 2n });
    expect(fr.records).toHaveLength(1);
    expect(fr.records[0]).toMatchObject({ seq: 11n, timestampUnixMs: 999n, subject: 'a.b', replyTo: '_INBOX.r', flags: 1, redelivered: true });
    expect(Array.from(fr.records[0]!.payload)).toEqual([9, 8]);
    expect(() => decodeFetchReply(frBytes.subarray(0, frBytes.length - 1))).toThrow(StreamsCodecError);
    expect(() => decodePubReply(new Uint8Array([1, 1, 0, 0, 0]))).toThrow(StreamsCodecError);

    const env: PushEnvelope = {
      redelivered: true,
      seq: 44n,
      timestampUnixMs: 1_700_000_000_123n,
      attempts: 3,
      recordFlags: 0,
      stream: 'PUSH',
      consumer: 'pc',
      subject: 'p.ok',
      replyTo: '_INBOX.r',
      payload: new Uint8Array([1, 2, 3]),
    };
    const envBytes = pushEnvelopeBytes(env);
    expect(decodePushEnvelope(envBytes)).toEqual(env);
    expect(() => decodePushEnvelope(envBytes.subarray(0, envBytes.length - 1))).toThrow(StreamsCodecError);
    expect(() => decodePushEnvelope(new Uint8Array([...envBytes, 1]))).toThrow(/trailing/);

    const ack = encodeAckRequest({ token: 't', nack: true, stream: 'S', consumer: 'C', seq: 77n });
    const av = new DataView(ack.buffer, ack.byteOffset, ack.byteLength);
    expect(av.getUint16(0, true)).toBe(1);
    expect(ack[3]).toBe(1); // version
    expect(ack[4]).toBe(1); // nack flag
  });
});

describe('StreamsClient control methods', () => {
  it('speaks JSON for INFO/CREATE/DELETE and binary for PUB/FETCH/ACK with token propagation', async () => {
    const fake = new FakeClient((subject) => {
      if (subject === '$STREAM.INFO') return { ok: true, requestId: 1, apiPrefix: '$STREAM.', brokerHealthy: true, streams: [], consumers: [] };
      if (subject === '$STREAM.CONSUMER.CREATE') return { ok: true, requestId: 2, stream: 'S', name: 'c', ephemeral: true, ackSeq: 0, firstSeq: 1, deliverSubject: 'deliver.x' };
      if (subject === '$STREAM.CONSUMER.DELETE') return { ok: true, requestId: 3, stream: 'S', name: 'c', deleted: true };
      if (subject === '$STREAM.PUB') return pubReply({ seq: 5n, synced: true, requestId: 4n });
      if (subject === '$STREAM.CONSUMER.FETCH') {
        return fetchReply({ requestId: 5n, ackSeq: 5n, records: [{ seq: 5n, subject: 's.x', payload: enc.encode('hi') }] });
      }
      return { ok: false, error: 'unexpected' };
    });
    const client = new StreamsClient(fake.asClient(), { apiToken: 'tok' });
    const info = await client.info();
    expect(info.ok).toBe(true);
    expect(JSON.parse(dec.decode(fake.requests[0]!.payload)).token).toBe('tok');

    const created = await client.createConsumer('S', 'c', { ephemeral: true, start: 'first', filterSubject: 's.*' });
    expect(created.deliverSubject).toBe('deliver.x');
    const createBody = JSON.parse(dec.decode(fake.requests[1]!.payload));
    expect(createBody).toMatchObject({ stream: 'S', name: 'c', ephemeral: true, start: 'first', filterSubject: 's.*', token: 'tok' });

    const deleted = await client.deleteConsumer('S', 'c');
    expect(deleted.deleted).toBe(true);

    const pub = await client.publish('S', 's.x', enc.encode('hi'), { replyTo: '_INBOX.r', sync: true, msgId: 9n });
    expect(pub).toMatchObject({ ok: true, seq: 5n, synced: true });
    const pubReq = fake.requests[3]!.payload;
    expect(dec.decode(pubReq.subarray(2, 5))).toBe('tok');

    const fetched = await client.fetch('S', 'c', { maxMessages: 2, ackSeq: 4n, nack: false, expiresMs: 100 });
    expect(fetched.records).toHaveLength(1);
    expect(dec.decode(fetched.records[0]!.payload)).toBe('hi');

    client.ack('S', 'c', 5n);
    client.nack('S', 'c', 6n);
    expect(fake.publishes.map((p) => p.subject)).toEqual(['$STREAM.ACK', '$STREAM.ACK']);
    expect(fake.publishes[0]!.payload[6]).toBe(0); // nack flag false (token 'tok' prefix 5 + version 1)
    expect(fake.publishes[1]!.payload[6]).toBe(1); // nack flag true

    // error responses surface as StreamsApiError
    const failing = new StreamsClient(new FakeClient((s) => s === '$STREAM.INFO' ? { ok: false, requestId: 1, error: 'unauthorized' } : {}).asClient());
    await expect(failing.info()).rejects.toBeInstanceOf(StreamsApiError);
  });

  it('subscribePush uses normal subscribe and auto-acks after handler resolves, nacks on throw', async () => {
    const fake = new FakeClient(() => ({ ok: true }));
    const client = new StreamsClient(fake.asClient(), { apiToken: 'tok' });
    const env = (seq: bigint): PushEnvelope => ({
      redelivered: false,
      seq,
      timestampUnixMs: 1n,
      attempts: 1,
      recordFlags: 0,
      stream: 'PUSH',
      consumer: 'pc',
      subject: 'p.x',
      replyTo: undefined,
      payload: new Uint8Array([1]),
    });
    const sub = client.subscribePush('deliver.x', (e) => {
      if (e.seq === 9n) throw new Error('boom');
      return Promise.resolve();
    });
    expect(fake.subs.size).toBe(1);
    const handler = fake.subs.get(sub.sid)!.handler;
    handler({ sid: 1, subject: 'deliver.x', replyTo: '$STREAM.ACK', payload: pushEnvelopeBytes(env(8n)) });
    await tick(); await tick();
    expect(fake.publishes).toHaveLength(1);
    expect(fake.publishes[0]!.subject).toBe('$STREAM.ACK');
    expect(fake.publishes[0]!.payload[6]).toBe(0); // ack
    handler({ sid: 1, subject: 'deliver.x', replyTo: '$STREAM.ACK', payload: pushEnvelopeBytes(env(9n)) });
    await tick(); await tick();
    expect(fake.publishes).toHaveLength(2);
    expect(fake.publishes[1]!.payload[6]).toBe(1); // nack
    sub.unsubscribe();
    expect(fake.subs.size).toBe(0);
  });

  it('consume() long-polls batches and piggybacks cumulative ackSeq on the next fetch', async () => {
    const fetches: Array<{ ackSeq: bigint; flags: number }> = [];
    const ac = new AbortController();
    const fake = new FakeClient((subject, payload) => {
      if (subject !== '$STREAM.CONSUMER.FETCH') return { ok: false };
      const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
      // tokenLen(0) at 0 -> version at 2, flags at 3, requestId at 4? token prefix is u16=0 so 2 bytes.
      const tokenLen = view.getUint16(0, true);
      const base = 2 + tokenLen;
      fetches.push({ flags: payload[base + 1]!, ackSeq: view.getBigUint64(base + 24, true) });
      if (fetches.length === 1) {
        return fetchReply({
          requestId: 1n,
          records: [
            { seq: 1n, subject: 's.1', payload: enc.encode('one') },
            { seq: 2n, subject: 's.2', payload: enc.encode('two') },
          ],
        });
      }
      ac.abort();
      return fetchReply({ requestId: 2n, records: [{ seq: 3n, subject: 's.3', payload: enc.encode('three') }] });
    });
    const client = new StreamsClient(fake.asClient());
    const got: bigint[] = [];
    for await (const rec of client.consume('S', 'C', { maxMessages: 10, longPollMs: 50, signal: ac.signal })) {
      got.push(rec.seq);
      if (got.length === 3) ac.abort();
    }
    expect(got).toEqual([1n, 2n, 3n]);
    expect(fetches).toHaveLength(2);
    expect(fetches[0]!.flags & 1).toBe(0); // first fetch has no ackSeq
    expect(fetches[1]!.flags & 1).toBe(1); // second fetch piggybacks ackSeq=2
    expect(fetches[1]!.ackSeq).toBe(2n);
  });
});
