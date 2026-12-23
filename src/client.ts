/**
 * BellowsClient — TypeScript client over BWP (PROTOCOL.md v0.1), mirroring the
 * C# BellowsClient's shape: connect handshake (§4), alias-cached publishes
 * (§5), sid-stable subscriptions (§6), inbox request/reply, PING/PONG echo,
 * publishes-while-down throw by design.
 *
 * Runtime support: Node.js ≥ 20 and Bun (uses only node:net / node:crypto /
 * Buffer — no runtime-specific APIs).
 *
 * Not in this scaffold yet (deliberate, TODO list in README): auto-reconnect +
 * subscription replay, client-side dead-server detection (§7 PONG-latency
 * rule), MPUB (CAP_MPUB body is undefined in v0).
 */
import { createConnection, Socket } from 'node:net';
import { randomBytes } from 'node:crypto';

import {
  CloseReason,
  CONTROL_BODY_MAX,
  FLAG_OPTIONAL,
  FrameKinds,
  RefMode,
  closeReasonName,
} from './wire/constants.js';
import { FrameReader, encodeFrame } from './wire/frame.js';
import type { FrameEnvelope } from './wire/frame.js';
import {
  decodeDeliver,
  decodeHello,
  decodeReg,
  decodeWelcome,
  encodePingBody,
  encodePub,
  encodeReg,
  encodeStart,
  encodeSub,
  encodeUnsub,
} from './wire/frames.js';
import type { Ref } from './wire/frames.js';
import { ByteReader, ByteWriter } from './wire/io.js';
import {
  ConnectionClosedError,
  ProtocolViolationError,
  RequestTimeoutError,
  ServerClosedError,
} from './errors.js';
import type {
  BellowsMessage,
  ClientOptions,
  MessageHandler,
  ServerInfo,
  Subscription,
} from './types.js';

export const DEFAULTS = {
  clientId: 'bellows-ts-client',
  connectTimeoutMs: 10_000,
  requestTimeoutMs: 5_000,
  reconnectBackoffMs: 50,
  reconnectMaxBackoffMs: 2_000,
};

class Deferred<T> {
  readonly promise: Promise<T>;
  private res!: (v: T) => void;
  private rej!: (e: unknown) => void;
  constructor() {
    this.promise = new Promise<T>((resolve, reject) => {
      this.res = resolve;
      this.rej = reject;
    });
  }
  resolve(v: T): void {
    this.res(v);
  }
  reject(e: unknown): void {
    this.rej(e);
  }
}

export interface CloseInfo {
  reason?: number;
  reasonName?: string;
  message?: string;
}

type HandshakeState = 'dialing' | 'awaiting-hello' | 'awaiting-welcome' | 'open';

/** CLOSE body: u16 reason, u16 reserved + string message (§3/§8). */
function encodeCloseBody(reason: number, message: string): Buffer {
  return new ByteWriter(8).u16(reason).u16(0).string(message).finish();
}

export class BellowsClient {
  private socket!: Socket;
  private reader!: FrameReader;
  private state: HandshakeState = 'dialing';
  private options: Required<
    Pick<ClientOptions, 'clientId' | 'connectTimeoutMs' | 'requestTimeoutMs'>
  >;
  private credentials: Pick<ClientOptions, 'token' | 'user' | 'password'>;

  /** Negotiated handshake facts; null until WELCOME. */
  info: ServerInfo | null = null;

  /** Resolves on close, whoever caused it (§8: CLOSE is the only termination). */
  readonly closed: Promise<CloseInfo>;

  // ---- aliases (§5) -------------------------------------------------------
  private aliases = new Map<string, number>();
  private nextAlias = 1;
  /** Server alias space (what the server references in DELIVER). */
  private serverAliases = new Map<number, string>();

  // ---- subscriptions (§6) -------------------------------------------------
  private handlers = new Map<number, MessageHandler>();
  private nextSid = 1;

  // ---- plumbing -----------------------------------------------------------
  private pingWaiters = new Map<bigint, Deferred<void>>();
  private requestWaiters = new Map<
    number,
    {
      resolve: (m: BellowsMessage) => void;
      reject: (e: unknown) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();
  private nextOpaque = 1n;
  private settled = false;
  private dialWaiter?: Deferred<void>;
  private connectTimer?: ReturnType<typeof setTimeout>;
  private hello?: ReturnType<typeof decodeHello>;
  private disconnectListeners: Array<(info: CloseInfo) => void> = [];

  private constructor(options: ClientOptions) {
    this.options = {
      clientId: options.clientId ?? DEFAULTS.clientId,
      connectTimeoutMs: options.connectTimeoutMs ?? DEFAULTS.connectTimeoutMs,
      requestTimeoutMs: options.requestTimeoutMs ?? DEFAULTS.requestTimeoutMs,
    };
    this.credentials = {
      token: options.token ?? '',
      user: options.user ?? '',
      password: options.password ?? '',
    };
    this.closed = new Promise<CloseInfo>((resolve) => {
      // settled exactly once, by finishClose()
      this.onSettled = resolve;
    });
  }

  private onSettled!: (info: CloseInfo) => void;

  // -------------------------------------------------------------------------
  // Connect (§4): TCP → HELLO → START (within authTimeoutMs) → WELCOME.
  // -------------------------------------------------------------------------
  static async connect(
    host: string,
    port: number,
    options: ClientOptions = {},
  ): Promise<BellowsClient> {
    const client = new BellowsClient(options);
    await client.dial(host, port);
    return client;
  }

  private async dial(host: string, port: number): Promise<void> {
    this.dialWaiter = new Deferred<void>();
    const socket = createConnection({ host, port });
    this.socket = socket;
    this.state = 'awaiting-hello';
    // §9 placeholder limit until HELLO advertises maxPayload; HELLO itself is
    // a control frame, capped at CONTROL_BODY_MAX.
    this.reader = new FrameReader(CONTROL_BODY_MAX);

    this.connectTimer = setTimeout(() => {
      this.dialWaiter?.reject(
        new RequestTimeoutError(`connect to ${host}:${port}`, this.options.connectTimeoutMs),
      );
      this.dialWaiter = undefined;
      socket.destroy();
    }, this.options.connectTimeoutMs);

    socket.once('error', (err: Error) => {
      this.dialWaiter?.reject(err);
      this.dialWaiter = undefined;
      this.finishClose({ message: `transport error: ${err.message}` });
    });
    socket.once('close', () =>
      this.finishClose({ message: 'transport closed' }),
    );
    socket.on('data', (chunk: Buffer) => this.onData(chunk));

    await this.dialWaiter.promise;
  }

  // -------------------------------------------------------------------------
  // The pump: handlers run on the pump — never block it (GUIDE.md nuance).
  // -------------------------------------------------------------------------
  private onData(chunk: Buffer): void {
    try {
      this.reader.feed(chunk);
      for (let env = this.reader.next(); env; env = this.reader.next()) {
        this.onFrame(env);
      }
    } catch (err) {
      this.violation(err instanceof Error ? err.message : String(err));
    }
  }

  private onFrame(env: FrameEnvelope): void {
    // §4: until WELCOME, only HELLO/WELCOME/CLOSE are legal inbound.
    if (this.state !== 'open') {
      switch (env.kind) {
        case FrameKinds.HELLO:
          this.onHello(env);
          return;
        case FrameKinds.WELCOME:
          this.onWelcome(env);
          return;
        case FrameKinds.CLOSE:
          this.onCloseFrame(env);
          return;
        default:
          this.violation(`frame kind 0x${env.kind.toString(16)} before WELCOME`);
          return;
      }
    }

    // OPTIONAL rule (§2): unknown kind with OPTIONAL set is skipped, zero
    // effect on state; otherwise loud UNKNOWN_KIND close.
    switch (env.kind) {
      case FrameKinds.PING: {
        const opaque = FrameReader.body(env).u64();
        this.writeRaw(encodeFrame(FrameKinds.PONG, encodePingBody(opaque)));
        return;
      }
      case FrameKinds.PONG: {
        const opaque = FrameReader.body(env).u64();
        this.pingWaiters.get(opaque)?.resolve();
        this.pingWaiters.delete(opaque);
        return;
      }
      case FrameKinds.CLOSE:
        this.onCloseFrame(env);
        return;
      case FrameKinds.REG: {
        const { alias, subject } = decodeReg(env.body);
        this.serverAliases.set(alias, subject);
        return;
      }
      case FrameKinds.DELIVER:
        this.onDeliver(decodeDeliver(env.body));
        return;
      case FrameKinds.HELLO:
      case FrameKinds.WELCOME:
        this.violation(`unexpected duplicate handshake frame 0x${env.kind.toString(16)}`);
        return;
      default:
        if (env.flags & FLAG_OPTIONAL) return;
        this.closeWith(
          CloseReason.UNKNOWN_KIND,
          `unknown frame kind 0x${env.kind.toString(16)}`,
        );
    }
  }

  private onHello(env: FrameEnvelope): void {
    if (this.state !== 'awaiting-hello') {
      this.violation('HELLO was not the first bytes the server sent (§4)');
      return;
    }
    const hello = decodeHello(env.body);
    this.hello = hello;
    if (hello.protocolVersion < 1) {
      // Client speaks protocolVersion 1; newer-than-server would be closed by
      // the server, an older server is VERSION_MISMATCH from our side (§4).
      this.closeWith(CloseReason.VERSION_MISMATCH, `server protocol ${hello.protocolVersion}`);
      return;
    }
    // §9: from here the reader cap is maxPayload + 128 (header + refs slack).
    this.reader = new FrameReader(hello.maxPayload + 128);
    this.state = 'awaiting-welcome';

    // START must arrive within authTimeoutMs — send immediately.
    this.writeRaw(
      encodeFrame(
        FrameKinds.START,
        encodeStart(
          this.options.clientId,
          this.credentials.token,
          this.credentials.user,
          this.credentials.password,
          1,
        ),
      ),
    );
  }

  private onWelcome(env: FrameEnvelope): void {
    if (this.state !== 'awaiting-welcome') {
      this.violation('WELCOME outside handshake');
      return;
    }
    const w = decodeWelcome(env.body);
    const hello = this.hello!;
    this.state = 'open';
    this.info = {
      serverId: w.serverId,
      protocolVersion: hello.protocolVersion,
      caps: hello.caps,
      grantedCaps: w.grantedCaps,
      maxPayload: hello.maxPayload,
      pingIntervalMs: hello.pingIntervalMs,
      pingMax: hello.pingMax,
      aliasMax: w.aliasMax,
      connId: w.connId,
      serverTimeMs: w.serverTimeMs,
    };
    if (this.connectTimer) {
      clearTimeout(this.connectTimer);
      this.connectTimer = undefined;
    }
    this.dialWaiter?.resolve();
    this.dialWaiter = undefined;
  }

  private onCloseFrame(env: FrameEnvelope): void {
    const r = FrameReader.body(env);
    const reason = r.u16();
    r.u16(); // reserved
    const message = r.string();
    this.finishClose({ reason, reasonName: closeReasonName(reason), message });
  }

  // -------------------------------------------------------------------------
  // Delivery (§6): payload already copied by decodeDeliver — the handler owns
  // it. Delivery to an unknown/removed sid is legal and dropped silently.
  // -------------------------------------------------------------------------
  private onDeliver(frame: ReturnType<typeof decodeDeliver>): void {
    const subject = this.resolveDeliveredSubject(frame);
    if (this.settled) return; // close raced a delivery in flight
    const msg: BellowsMessage = {
      sid: frame.sid,
      subject,
      replyTo:
        frame.reply.mode === RefMode.Inline ? frame.reply.inline : undefined,
      payload: frame.payload,
    };

    // Request/reply: first delivery on an inbox sid settles the waiter.
    const waiter = this.requestWaiters.get(frame.sid);
    if (waiter) {
      this.requestWaiters.delete(frame.sid);
      this.handlers.delete(frame.sid);
      clearTimeout(waiter.timer);
      waiter.resolve(msg);
      this.writeRaw(encodeFrame(FrameKinds.UNSUB, encodeUnsub(frame.sid, 1)));
      return;
    }

    const handler = this.handlers.get(frame.sid);
    if (!handler) return; // race with UNSUB: legal, drop
    void handler(msg); // pump discipline: never awaited here
  }

  private resolveDeliveredSubject(frame: ReturnType<typeof decodeDeliver>): string {
    if (frame.subject.mode === RefMode.Inline) return frame.subject.inline ?? '';
    const found = this.serverAliases.get(frame.subject.alias);
    if (found === undefined) {
      // The server referenced an alias it never REG'd — loud local failure.
      this.violation(`DELIVER references unknown server alias ${frame.subject.alias}`);
      return '';
    }
    return found;
  }

  // -------------------------------------------------------------------------
  // Public API
  // -------------------------------------------------------------------------

  /** Subscribe with alias-cached subject (a conformant client REGs before SUB). */
  subscribe(
    subject: string,
    handler: MessageHandler,
    opts: { queue?: string } = {},
  ): Subscription {
    this.assertOpen();
    const sid = this.nextSid++;
    const subjRef = this.aliasRef(subject);
    // Scaffold keeps the queue group inline (one-shot escape hatch, §5);
    // REG-cached queue names are the hot-path upgrade.
    const queueRef: Ref | undefined = opts.queue
      ? { mode: RefMode.Inline, subject: opts.queue }
      : undefined;
    this.writeRaw(encodeFrame(FrameKinds.SUB, encodeSub(sid, subjRef, queueRef)));
    this.handlers.set(sid, handler);
    return {
      sid,
      subject,
      queue: opts.queue,
      unsubscribe: (maxMsgs = 0) => this.unsubscribe(sid, maxMsgs),
    };
  }

  unsubscribe(sid: number, maxMsgs = 0): void {
    this.assertOpen();
    this.writeRaw(encodeFrame(FrameKinds.UNSUB, encodeUnsub(sid, maxMsgs)));
    if (maxMsgs === 0) this.handlers.delete(sid); // immediate removal (§6)
  }

  /** Alias hot path: first publish to a subject REGs it, then a 12-byte PUB. */
  publish(
    subject: string,
    payload: Uint8Array = new Uint8Array(0),
    replyTo?: string,
  ): void {
    this.assertOpen();
    const maxPayload = this.info?.maxPayload;
    if (maxPayload !== undefined && payload.length > maxPayload) {
      throw new ProtocolViolationError(
        `payload ${payload.length} exceeds negotiated maxPayload ${maxPayload}`,
      );
    }
    const replyRef: Ref | undefined = replyTo
      ? { mode: RefMode.Inline, subject: replyTo }
      : undefined;
    this.writeRaw(
      encodeFrame(FrameKinds.PUB, encodePub(this.aliasRef(subject), payload, replyRef)),
    );
  }

  /** Inbox request/reply: unique inline inbox, first DELIVER settles (§6). */
  request(
    subject: string,
    payload: Uint8Array = new Uint8Array(0),
    timeoutMs?: number,
  ): Promise<BellowsMessage> {
    this.assertOpen();
    const deadline = timeoutMs ?? this.options.requestTimeoutMs;
    const inbox = `_INBOX.${randomBytes(8).toString('hex')}`;
    const sid = this.nextSid++;
    const timer = setTimeout(() => {
      const waiter = this.requestWaiters.get(sid);
      if (waiter) {
        this.requestWaiters.delete(sid);
        this.handlers.delete(sid);
        waiter.reject(new RequestTimeoutError(subject, deadline));
      }
    }, deadline);

    return new Promise<BellowsMessage>((resolve, reject) => {
      this.requestWaiters.set(sid, { resolve, reject, timer });
      this.handlers.set(sid, () => {}); // deliveries settle via requestWaiters
      this.writeRaw(
        encodeFrame(
          FrameKinds.SUB,
          encodeSub(sid, { mode: RefMode.Inline, subject: inbox }),
        ),
      );
      this.writeRaw(
        encodeFrame(
          FrameKinds.PUB,
          encodePub(this.aliasRef(subject), payload, {
            mode: RefMode.Inline,
            subject: inbox,
          }),
        ),
      );
    });
  }

  /** One round-trip PING; resolves on the echoed PONG (§7). */
  async ping(timeoutMs = 5_000): Promise<void> {
    this.assertOpen();
    const opaque = this.nextOpaque++;
    const d = new Deferred<void>();
    this.pingWaiters.set(opaque, d);
    this.writeRaw(encodeFrame(FrameKinds.PING, encodePingBody(opaque)));
    const timer = setTimeout(() => {
      if (this.pingWaiters.delete(opaque)) {
        d.reject(new RequestTimeoutError('PING', timeoutMs));
      }
    }, timeoutMs);
    try {
      await d.promise;
    } finally {
      clearTimeout(timer);
    }
  }

  /** Voluntary clean close (§8): CLOSE frame, then TCP FIN. */
  async close(message = ''): Promise<void> {
    if (this.settled) return;
    this.writeRaw(
      encodeFrame(FrameKinds.CLOSE, encodeCloseBody(CloseReason.NORMAL, message)),
    );
    // We stop reading after sending (§8); the reason we sent is the one `closed`
    // reports — a peer FIN after our CLOSE must not rewrite it.
    this.finishClose({ reason: CloseReason.NORMAL, reasonName: 'NORMAL', message });
    await this.closed;
  }

  /** Close with a specific wire reason (protocol errors, VERSION_MISMATCH…). */
  private closeWith(reason: number, message: string): void {
    if (this.settled) return;
    this.writeRaw(encodeFrame(FrameKinds.CLOSE, encodeCloseBody(reason, message)));
    this.finishClose({ reason, reasonName: closeReasonName(reason), message });
  }

  /** Subscribe to the terminal close event (in addition to `closed`). */
  onDisconnect(fn: (info: CloseInfo) => void): void {
    this.disconnectListeners.push(fn);
  }

  // -------------------------------------------------------------------------
  // Alias registry (§5): bindings immutable per connection; alias-0 and
  // re-binding are loud failures.
  // -------------------------------------------------------------------------
  private aliasRef(subject: string): Ref {
    const existing = this.aliases.get(subject);
    if (existing !== undefined) return { mode: RefMode.Alias, alias: existing };
    const aliasMax = this.info?.aliasMax;
    if (aliasMax !== undefined && this.nextAlias > aliasMax) {
      throw new ConnectionClosedError(`aliasMax ${aliasMax} exhausted`);
    }
    const alias = this.nextAlias++;
    this.writeRaw(encodeFrame(FrameKinds.REG, encodeReg(alias, subject)));
    this.aliases.set(subject, alias);
    return { mode: RefMode.Alias, alias };
  }

  // -------------------------------------------------------------------------
  // Shutdown paths
  // -------------------------------------------------------------------------
  private violation(message: string): void {
    this.closeWith(CloseReason.PROTOCOL_VIOLATION, message);
  }

  private assertOpen(): void {
    if (this.settled || this.state !== 'open') {
      throw new ConnectionClosedError(); // publishes-while-down throw by design
    }
  }

  private finishClose(info: CloseInfo): void {
    if (this.settled) return;
    this.settled = true;
    if (this.connectTimer) {
      clearTimeout(this.connectTimer);
      this.connectTimer = undefined;
    }
    const err =
      info.reason !== undefined
        ? new ServerClosedError(info.reason, info.message ?? '')
        : new ConnectionClosedError(info.message);
    for (const w of this.requestWaiters.values()) {
      clearTimeout(w.timer);
      w.reject(err);
    }
    this.requestWaiters.clear();
    for (const d of this.pingWaiters.values()) d.reject(err);
    this.pingWaiters.clear();
    this.dialWaiter?.reject(err);
    this.dialWaiter = undefined;
    // end(), not destroy(): destroy can discard queued bytes (e.g. the CLOSE
    // frame we just wrote) — §8 says both sides SHOULD send CLOSE and the FIN
    // follows it. On a dead transport destroy already happened or the error
    // listener tears down.
    try {
      this.socket?.end();
    } catch {
      /* already torn down */
    }
    this.onSettled(info);
    for (const fn of this.disconnectListeners) fn(info);
  }

  private writeRaw(frame: Buffer): void {
    if (this.settled) throw new ConnectionClosedError();
    this.socket.write(frame);
  }
}
