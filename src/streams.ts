/**
 * `bellows-ts/streams` — pure TypeScript client for Bellows Streams (docs/STREAMS.md §6/§7).
 *
 * Browser-safe: Uint8Array/DataView/TextEncoder/TextDecoder only, zero node:* imports.
 * Binary control codecs match the C# `Bellows.Streams.Wire.ControlWire` layouts exactly; JSON
 * endpoints use the camelCase DTOs. Pull `fetch`/`publish` requests use `BellowsClient.request`
 * (its inline inbox burns no aliases); acks publish to the single constant `$STREAM.ACK` subject.
 * Push delivery envelopes are parsed via DataView and auto-acked/nacked after the handler promise
 * settles; the subscribe uses the underlying client's normal `subscribe`, so auto-reconnect replays
 * it sid-stably.
 */
import type { BellowsClient } from './client-core.js';
import type { BellowsMessage, Subscription } from './types.js';

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder('utf-8');

export class StreamsCodecError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'StreamsCodecError';
  }
}

export class StreamsApiError extends Error {
  constructor(
    message: string,
    public readonly code?: string,
  ) {
    super(message);
    this.name = 'StreamsApiError';
  }
}

// ---------------------------------------------------------------------------- readers/writers
class Writer {
  private buf: Uint8Array;
  private view: DataView;
  private pos = 0;

  constructor(initial = 64) {
    this.buf = new Uint8Array(initial);
    this.view = new DataView(this.buf.buffer);
  }

  private ensure(n: number): void {
    if (this.pos + n <= this.buf.length) return;
    let cap = this.buf.length * 2 || 64;
    while (cap < this.pos + n) cap *= 2;
    const next = new Uint8Array(cap);
    next.set(this.buf.subarray(0, this.pos));
    this.buf = next;
    this.view = new DataView(next.buffer);
  }

  u8(v: number): this {
    this.ensure(1);
    this.buf[this.pos++] = v & 0xff;
    return this;
  }
  u16(v: number): this {
    this.ensure(2);
    this.view.setUint16(this.pos, v, true);
    this.pos += 2;
    return this;
  }
  u32(v: number): this {
    this.ensure(4);
    this.view.setUint32(this.pos, v >>> 0, true);
    this.pos += 4;
    return this;
  }
  u64(v: bigint): this {
    this.ensure(8);
    this.view.setBigUint64(this.pos, BigInt.asUintN(64, v), true);
    this.pos += 8;
    return this;
  }
  i64(v: bigint): this {
    this.ensure(8);
    this.view.setBigInt64(this.pos, BigInt.asIntN(64, v), true);
    this.pos += 8;
    return this;
  }
  raw(bytes: Uint8Array): this {
    this.ensure(bytes.length);
    this.buf.set(bytes, this.pos);
    this.pos += bytes.length;
    return this;
  }
  tokenPrefix(token: string | undefined): this {
    const bytes = token ? utf8Encoder.encode(token) : EMPTY;
    this.u16(bytes.length);
    return this.raw(bytes);
  }
  lenString(s: string): this {
    const bytes = utf8Encoder.encode(s);
    this.u32(bytes.length);
    return this.raw(bytes);
  }
  finish(): Uint8Array {
    return this.buf.slice(0, this.pos);
  }
}

const EMPTY = new Uint8Array(0);

class Reader {
  private readonly buf: Uint8Array;
  private readonly view: DataView;
  private pos = 0;

  constructor(buf: Uint8Array) {
    this.buf = buf;
    this.view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  }

  private need(n: number): void {
    if (n < 0 || this.pos + n > this.buf.length) {
      throw new StreamsCodecError(`truncated streams control frame: need ${n} bytes, have ${this.buf.length - this.pos}`);
    }
  }
  get atEnd(): boolean {
    return this.pos === this.buf.length;
  }
  u8(): number {
    this.need(1);
    return this.buf[this.pos++]!;
  }
  u16(): number {
    this.need(2);
    const v = this.view.getUint16(this.pos, true);
    this.pos += 2;
    return v;
  }
  u32(): number {
    this.need(4);
    const v = this.view.getUint32(this.pos, true);
    this.pos += 4;
    return v;
  }
  u64(): bigint {
    this.need(8);
    const v = this.view.getBigUint64(this.pos, true);
    this.pos += 8;
    return v;
  }
  i64(): bigint {
    this.need(8);
    const v = this.view.getBigInt64(this.pos, true);
    this.pos += 8;
    return v;
  }
  raw(n: number): Uint8Array {
    this.need(n);
    const out = this.buf.slice(this.pos, this.pos + n);
    this.pos += n;
    return out;
  }
  tokenPrefix(): Uint8Array {
    return this.raw(this.u16());
  }
  lenString(): string {
    return utf8Decoder.decode(this.raw(this.len32(1 << 20)));
  }
  len32(max: number): number {
    const n = this.u32();
    if (n > max) throw new StreamsCodecError(`length ${n} exceeds bound ${max}`);
    return n;
  }
  checkEnd(): void {
    if (!this.atEnd) throw new StreamsCodecError('trailing bytes in streams control frame');
  }
}

// ---------------------------------------------------------------------------- public types
export interface StreamsClientOptions {
  apiPrefix?: string;
  apiToken?: string;
}

export interface PushConfig {
  deliverSubject: string;
  maxInFlight?: number;
  maxInFlightBytes?: number;
  ackWaitMs?: number;
  maxDeliveries?: number;
  ackPolicy?: 'explicit' | 'none';
}

export interface CreateConsumerOptions {
  ephemeral?: boolean;
  filterSubject?: string;
  start?: string;
  push?: PushConfig;
}

export interface InfoStream {
  name: string;
  subjects: string[];
  firstSeq: number;
  lastSeq: number;
  lastCommittedSeq: number;
  segmentCount: number;
  segmentBytes: number;
  maxSegments?: number;
  maxBytes?: number;
}

export interface InfoConsumer {
  stream: string;
  name: string;
  ephemeral: boolean;
  filterSubject?: string;
  start: string;
  ackSeq: number;
  leaseActive: boolean;
  leaseFrom: number;
  leaseTo: number;
  leaseDeadlineUnixMs: number;
  deliverSubject?: string;
  ackFloor: number;
  pumpCursor: number;
  inFlight: number;
  inFlightBytes: number;
  parked: number;
  ackPolicy?: string;
}

export interface InfoResponse {
  ok: boolean;
  error?: string;
  requestId: number;
  apiPrefix: string;
  brokerHealthy: boolean;
  ingested: number;
  droppedIngest: number;
  skippedReserved: number;
  gapMarkers: number;
  healthProbes: number;
  healthFailures: number;
  streams: InfoStream[];
  consumers: InfoConsumer[];
}

export interface CreateConsumerResponse {
  ok: boolean;
  error?: string;
  requestId: number;
  stream?: string;
  name?: string;
  ephemeral?: boolean;
  filterSubject?: string;
  start?: string;
  ackSeq?: number;
  firstSeq?: number;
  deliverSubject?: string;
}

export interface DeleteConsumerResponse {
  ok: boolean;
  error?: string;
  requestId: number;
  stream?: string;
  name?: string;
  deleted?: boolean;
}

export interface PubReply {
  ok: boolean;
  synced: boolean;
  deduplicated: boolean;
  requestId: bigint;
  seq: bigint;
  error?: string;
}

export interface FetchRecord {
  seq: bigint;
  timestampUnixMs: bigint;
  subject: string;
  replyTo?: string;
  payload: Uint8Array;
  flags: number;
  redelivered: boolean;
}

export interface FetchReply {
  ok: boolean;
  redelivered: boolean;
  more: boolean;
  requestId: bigint;
  ackSeq: bigint;
  leaseFrom: bigint;
  leaseTo: bigint;
  leaseDeadlineUnixMs: bigint;
  skipped: bigint;
  error?: string;
  records: FetchRecord[];
}

export interface PushEnvelope {
  redelivered: boolean;
  seq: bigint;
  timestampUnixMs: bigint;
  attempts: number;
  recordFlags: number;
  stream: string;
  consumer: string;
  subject: string;
  replyTo?: string;
  payload: Uint8Array;
}

export interface PublishOptions {
  replyTo?: string;
  sync?: boolean;
  msgId?: bigint;
  timeoutMs?: number;
}

export interface FetchOptions {
  maxMessages?: number;
  ackSeq?: bigint;
  nack?: boolean;
  expiresMs?: number;
  timeoutMs?: number;
}

export interface ConsumeOptions {
  maxMessages?: number;
  longPollMs?: number;
  signal?: AbortSignal;
  timeoutMs?: number;
}

// ---------------------------------------------------------------------------- binary codecs
export function encodePubRequest(opts: {
  token?: string;
  sync?: boolean;
  requestId: bigint;
  msgId?: bigint;
  stream: string;
  subject: string;
  replyTo?: string;
  payload: Uint8Array;
}): Uint8Array {
  const stream = utf8Encoder.encode(opts.stream);
  const subject = utf8Encoder.encode(opts.subject);
  const replyTo = opts.replyTo ? utf8Encoder.encode(opts.replyTo) : EMPTY;
  return new Writer(64 + stream.length + subject.length + replyTo.length + opts.payload.length)
    .tokenPrefix(opts.token)
    .u8(1)
    .u8(opts.sync ? 1 : 0)
    .u16(0)
    .u64(opts.requestId)
    .u64(opts.msgId ?? 0n)
    .u32(stream.length)
    .u32(subject.length)
    .u32(replyTo.length)
    .u32(opts.payload.length)
    .raw(stream)
    .raw(subject)
    .raw(replyTo)
    .raw(opts.payload)
    .finish();
}

export function decodePubReply(data: Uint8Array): PubReply {
  const r = new Reader(data);
  const version = r.u8();
  const ok = r.u8();
  const flags = r.u8();
  r.u8();
  if (version !== 1) throw new StreamsCodecError(`bad PUB reply version ${version}`);
  const requestId = r.u64();
  const seq = r.u64();
  const errorLen = r.len32(1 << 20);
  const error = errorLen === 0 ? undefined : utf8Decoder.decode(r.raw(errorLen));
  r.checkEnd();
  return {
    ok: ok !== 0,
    synced: (flags & 1) !== 0,
    deduplicated: (flags & 2) !== 0,
    requestId,
    seq,
    error,
  };
}

export function encodeFetchRequest(opts: {
  token?: string;
  requestId: bigint;
  stream: string;
  consumer: string;
  maxMessages?: number;
  ackSeq?: bigint;
  nack?: boolean;
  expiresMs?: number;
}): Uint8Array {
  const stream = utf8Encoder.encode(opts.stream);
  const consumer = utf8Encoder.encode(opts.consumer);
  const flags = (opts.ackSeq !== undefined ? 1 : 0) | (opts.nack ? 2 : 0);
  return new Writer(64 + stream.length + consumer.length)
    .tokenPrefix(opts.token)
    .u8(1)
    .u8(flags)
    .u16(0)
    .u64(opts.requestId)
    .u32(stream.length)
    .u32(consumer.length)
    .u32(opts.maxMessages ?? 0)
    .u64(opts.ackSeq ?? 0n)
    .u32(opts.expiresMs ?? 0)
    .raw(stream)
    .raw(consumer)
    .finish();
}

export function decodeFetchReply(data: Uint8Array): FetchReply {
  const r = new Reader(data);
  const version = r.u8();
  const ok = r.u8();
  const flags = r.u8();
  r.u8();
  if (version !== 1) throw new StreamsCodecError(`bad FETCH reply version ${version}`);
  const requestId = r.u64();
  const errorLen = r.len32(1 << 20);
  const recordCount = r.u32();
  if (recordCount > 1_000_000) throw new StreamsCodecError('FETCH record count out of bounds');
  const ackSeq = r.u64();
  const leaseFrom = r.u64();
  const leaseTo = r.u64();
  const leaseDeadlineUnixMs = r.i64();
  const skipped = r.u64();
  r.u32(); // reserved2
  const error = errorLen === 0 ? undefined : utf8Decoder.decode(r.raw(errorLen));
  const records: FetchRecord[] = [];
  for (let i = 0; i < recordCount; i++) {
    const seq = r.u64();
    const timestampUnixMs = r.i64();
    const subjectLen = r.len32(1 << 20);
    const replyLen = r.len32(1 << 20);
    const payloadLen = r.len32(64 << 20);
    const recFlags = r.u32();
    const deliveryFlags = r.u32();
    const subject = utf8Decoder.decode(r.raw(subjectLen));
    const replyRaw = r.raw(replyLen);
    const payload = r.raw(payloadLen);
    records.push({
      seq,
      timestampUnixMs,
      subject,
      replyTo: replyLen === 0 ? undefined : utf8Decoder.decode(replyRaw),
      payload,
      flags: recFlags,
      redelivered: (deliveryFlags & 1) !== 0,
    });
  }
  r.checkEnd();
  return {
    ok: ok !== 0,
    redelivered: (flags & 1) !== 0,
    more: (flags & 2) !== 0,
    requestId,
    ackSeq,
    leaseFrom,
    leaseTo,
    leaseDeadlineUnixMs,
    skipped,
    error,
    records,
  };
}

export function encodeAckRequest(opts: {
  token?: string;
  nack: boolean;
  stream: string;
  consumer: string;
  seq: bigint;
}): Uint8Array {
  const stream = utf8Encoder.encode(opts.stream);
  const consumer = utf8Encoder.encode(opts.consumer);
  return new Writer(64 + stream.length + consumer.length)
    .tokenPrefix(opts.token)
    .u8(1)
    .u8(opts.nack ? 1 : 0)
    .u16(0)
    .u32(stream.length)
    .u32(consumer.length)
    .u64(opts.seq)
    .raw(stream)
    .raw(consumer)
    .finish();
}

export function decodePushEnvelope(data: Uint8Array): PushEnvelope {
  const r = new Reader(data);
  const version = r.u8();
  const flags = r.u8();
  r.u16();
  if (version !== 1) throw new StreamsCodecError(`bad push envelope version ${version}`);
  const seq = r.u64();
  const timestampUnixMs = r.i64();
  const attempts = r.u32();
  const recordFlags = r.u32();
  const streamLen = r.len32(256);
  const consumerLen = r.len32(256);
  const subjectLen = r.len32(1 << 20);
  const replyLen = r.len32(1 << 20);
  const payloadLen = r.len32(64 << 20);
  const stream = utf8Decoder.decode(r.raw(streamLen));
  const consumer = utf8Decoder.decode(r.raw(consumerLen));
  const subject = utf8Decoder.decode(r.raw(subjectLen));
  const replyRaw = r.raw(replyLen);
  const payload = r.raw(payloadLen);
  r.checkEnd();
  return {
    redelivered: (flags & 1) !== 0,
    seq,
    timestampUnixMs,
    attempts,
    recordFlags,
    stream,
    consumer,
    subject,
    replyTo: replyLen === 0 ? undefined : utf8Decoder.decode(replyRaw),
    payload,
  };
}

// ---------------------------------------------------------------------------- client
export class StreamsClient {
  readonly apiPrefix: string;
  private readonly apiToken?: string;
  private nextRequestId = 1;

  constructor(
    private readonly client: BellowsClient,
    options: StreamsClientOptions = {},
  ) {
    this.apiPrefix = options.apiPrefix ?? '$STREAM.';
    this.apiToken = options.apiToken;
  }

  private id(): bigint {
    return BigInt(this.nextRequestId++);
  }

  private async requestJson(subject: string, body: Record<string, unknown>, timeoutMs?: number): Promise<any> {
    const payload = utf8Encoder.encode(JSON.stringify(body));
    const msg: BellowsMessage = await this.client.request(this.apiPrefix + subject, payload, timeoutMs);
    try {
      return JSON.parse(utf8Decoder.decode(msg.payload));
    } catch (e) {
      throw new StreamsCodecError(`malformed ${subject} JSON response: ${String(e)}`);
    }
  }

  async info(timeoutMs?: number): Promise<InfoResponse> {
    const resp = (await this.requestJson('INFO', { requestId: this.nextRequestId++, token: this.apiToken }, timeoutMs)) as InfoResponse;
    if (!resp.ok) throw new StreamsApiError(resp.error ?? 'INFO failed');
    return resp;
  }

  async createConsumer(
    stream: string,
    name: string,
    opts: CreateConsumerOptions = {},
    timeoutMs?: number,
  ): Promise<CreateConsumerResponse> {
    const resp = (await this.requestJson(
      'CONSUMER.CREATE',
      {
        requestId: this.nextRequestId++,
        token: this.apiToken,
        stream,
        name,
        ephemeral: opts.ephemeral ?? false,
        filterSubject: opts.filterSubject,
        start: opts.start,
        push: opts.push,
      },
      timeoutMs,
    )) as CreateConsumerResponse;
    if (!resp.ok) throw new StreamsApiError(resp.error ?? 'CONSUMER.CREATE failed');
    return resp;
  }

  async deleteConsumer(stream: string, name: string, timeoutMs?: number): Promise<DeleteConsumerResponse> {
    const resp = (await this.requestJson(
      'CONSUMER.DELETE',
      { requestId: this.nextRequestId++, token: this.apiToken, stream, name },
      timeoutMs,
    )) as DeleteConsumerResponse;
    if (!resp.ok) throw new StreamsApiError(resp.error ?? 'CONSUMER.DELETE failed');
    return resp;
  }

  async publish(
    stream: string,
    subject: string,
    payload: Uint8Array = EMPTY,
    opts: PublishOptions = {},
  ): Promise<PubReply> {
    const frame = encodePubRequest({
      token: this.apiToken,
      sync: opts.sync ?? false,
      requestId: this.id(),
      msgId: opts.msgId,
      stream,
      subject,
      replyTo: opts.replyTo,
      payload,
    });
    const msg = await this.client.request(this.apiPrefix + 'PUB', frame, opts.timeoutMs);
    const reply = decodePubReply(msg.payload);
    if (!reply.ok) throw new StreamsApiError(reply.error ?? 'PUB failed');
    return reply;
  }

  async fetch(stream: string, consumer: string, opts: FetchOptions = {}): Promise<FetchReply> {
    const expiresMs = Math.max(0, opts.expiresMs ?? 0);
    const frame = encodeFetchRequest({
      token: this.apiToken,
      requestId: this.id(),
      stream,
      consumer,
      maxMessages: opts.maxMessages,
      ackSeq: opts.ackSeq,
      nack: opts.nack,
      expiresMs,
    });
    const defaultTimeout = 5_000 + Math.min(expiresMs, 30_000);
    const msg = await this.client.request(
      this.apiPrefix + 'CONSUMER.FETCH',
      frame,
      opts.timeoutMs ?? defaultTimeout,
    );
    const reply = decodeFetchReply(msg.payload);
    if (!reply.ok) throw new StreamsApiError(reply.error ?? 'CONSUMER.FETCH failed');
    return reply;
  }

  ack(stream: string, consumer: string, seq: bigint): void {
    this.sendAck(stream, consumer, seq, false, this.apiPrefix + 'ACK');
  }

  nack(stream: string, consumer: string, seq: bigint): void {
    this.sendAck(stream, consumer, seq, true, this.apiPrefix + 'ACK');
  }

  private sendAck(stream: string, consumer: string, seq: bigint, nack: boolean, subject: string): void {
    const frame = encodeAckRequest({ token: this.apiToken, nack, stream, consumer, seq });
    this.client.publish(subject, frame);
  }

  /**
   * Subscribe a push consumer's deliverSubject (underlying client `subscribe` -> auto-reconnect
   * replays it sid-stably). Each delivery's DataView-decoded PushEnvelope runs through `handler`;
   * `Promise.resolve(handler(...)).then(ack, nack)` publishes the binary ACK to the envelope's
   * replyTo (the fixed `$STREAM.ACK` subject), nacking if the handler throws/rejects.
   */
  subscribePush(
    deliverSubject: string,
    handler: (env: PushEnvelope) => void | Promise<void>,
  ): Subscription {
    return this.client.subscribe(deliverSubject, (msg) => {
      let env: PushEnvelope;
      try {
        env = decodePushEnvelope(msg.payload);
      } catch {
        return;
      }
      const replySubject = msg.replyTo ?? this.apiPrefix + 'ACK';
      void Promise.resolve()
        .then(() => handler(env))
        .then(
          () => {
            try { this.sendAck(env.stream, env.consumer, env.seq, false, replySubject); } catch { /* link down */ }
          },
          () => {
            try { this.sendAck(env.stream, env.consumer, env.seq, true, replySubject); } catch { /* link down */ }
          },
        );
    });
  }

  /**
   * Pull iterator: long-polls Fetch batches, yields records, and piggybacks the cumulative ackSeq
   * on the next Fetch once the caller advances past a yield (auto-ack is not sent for a record the
   * caller abandoned by breaking out early — at-least-once honesty).
   */
  async *consume(
    stream: string,
    consumer: string,
    opts: ConsumeOptions = {},
  ): AsyncGenerator<FetchRecord, void, void> {
    const signal = opts.signal;
    const longPollMs = opts.longPollMs ?? 2_000;
    let pendingAck: bigint | undefined;
    while (!(signal?.aborted ?? false)) {
      const batch = await this.fetch(stream, consumer, {
        maxMessages: opts.maxMessages,
        ackSeq: pendingAck,
        expiresMs: longPollMs,
        timeoutMs: opts.timeoutMs,
      });
      pendingAck = undefined;
      if (batch.records.length === 0) {
        if (longPollMs <= 0) await new Promise((r) => setTimeout(r, 10));
        continue;
      }
      for (const rec of batch.records) {
        yield rec;
        pendingAck = rec.seq;
      }
    }
  }
}
