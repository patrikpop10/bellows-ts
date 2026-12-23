/**
 * BellowsClient — TypeScript client over BWP (PROTOCOL.md v0.1): handshake (§4),
 * alias-cached publishes (§5), sid-stable subscriptions (§6), inbox request/reply,
 * PING/PONG echo, publishes-while-down throw by design.
 *
 * Transport-agnostic over `Transport` (TCP via `node:net` registered by the Node
 * entry `client.ts`; WebSocket in browsers/Bun/Node 22+ — imports ZERO node:* modules).
 *
 * Defaults are 100% backwards-compatible with 0.1.x: `autoReconnect` defaults to false
 * (first link drop settles `closed` and subsequent publishes throw ConnectionClosedError
 * without queueing) and client-driven heartbeat PINGs start only after WELCOME using the
 * server's own advertised `pingIntervalMs`/`pingMax` (default 5 s / 3 → first PING at 5 s).
 *
 * Opt-in `autoReconnect: true` adds sid/queue-stable subscription replay after WELCOME
 * and dead-server detection (`heartbeat`, §7). MPUB stays unimplemented (CAP_MPUB body
 * undefined in v0). Browser support and reconnect design notes: README.md.
 */
import {
  CloseReason,
  CONTROL_BODY_MAX,
  FLAG_OPTIONAL,
  FrameKinds,
  PROTOCOL_VERSION,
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
import { ByteWriter } from './wire/io.js';
import {
  BellowsError,
  ConnectionClosedError,
  ProtocolViolationError,
  RequestTimeoutError,
  ServerClosedError,
} from './errors.js';
import type {
  BellowsMessage,
  ClientOptions,
  CloseInfo,
  ConnectionState,
  MessageHandler,
  ReconnectingInfo,
  ServerInfo,
  Subscription,
} from './types.js';
import { WebSocketTransport } from './transports/websocket.js';
import {
  getTcpFactory,
  requireTcpFactory,
  type Transport,
  type TransportFactory,
} from './transport.js';

export type { CloseInfo } from './types.js';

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

type HandshakeState =
  | 'dialing'
  | 'awaiting-hello'
  | 'awaiting-welcome'
  | 'open'
  | 'reconnecting'
  | 'closed';

type DialTarget =
  | { kind: 'tcp'; host: string; port: number; label: string }
  | { kind: 'ws'; url: string; label: string };

interface SubRecord {
  sid: number;
  subject: string;
  queue?: string;
  handler: MessageHandler;
  /** Tail-unsub (`UNSUB(sid, maxMsgs > 0)`) remaining deliveries before local removal. */
  tailRemaining?: number;
}

/** CLOSE body: u16 reason, u16 reserved + string message (§3/§8). */
function encodeCloseBody(reason: number, message: string): Uint8Array {
  return new ByteWriter(8).u16(reason).u16(0).string(message).finish();
}

function randomInboxToken(): string {
  const bytes = new Uint8Array(8);
  const c = (globalThis as unknown as { crypto?: { getRandomValues(a: Uint8Array): void } }).crypto;
  if (c && typeof c.getRandomValues === 'function') {
    c.getRandomValues(bytes);
  } else {
    for (let i = 0; i < bytes.length; i++) bytes[i] = Math.floor(Math.random() * 256);
  }
  let s = '';
  for (let i = 0; i < bytes.length; i++) s += bytes[i]!.toString(16).padStart(2, '0');
  return s;
}

function wsUrlFromHostPort(host: string, port: number, secure = false): string {
  const h = host.includes(':') && !host.startsWith('[') ? `[${host}]` : host;
  return `${secure ? 'wss' : 'ws'}://${h}:${port}/bwp`;
}

/** Normalizes an explicit ws:// / wss:// URL: bare origin with no path defaults to /bwp (bell default
 * WsPath). An explicit path (including trailing `/`) is preserved verbatim. */
function normalizeWsUrl(raw: string): string {
  const m = raw.match(/^(wss?:\/\/)([^/?#]+)(.*)$/i);
  if (!m) return raw;
  const rest = m[3] ?? '';
  if (rest === '') return `${m[1]}${m[2]}/bwp`;
  return raw;
}

/** Default non-retryable close reasons (fatal auth/protocol/state errors — never hot-loop them). */
const NON_RETRYABLE_REASONS = new Set<number>([
  CloseReason.NORMAL,
  CloseReason.AUTH_FAILED,
  CloseReason.AUTH_TIMEOUT,
  CloseReason.PROTOCOL_VIOLATION,
  CloseReason.BAD_FRAME,
  CloseReason.UNKNOWN_KIND,
  CloseReason.PAYLOAD_TOO_BIG,
  CloseReason.MAX_SUBSCRIPTIONS,
  CloseReason.MAX_ALIASES,
  CloseReason.BAD_ALIAS,
  CloseReason.DUPLICATE_SID,
  CloseReason.VERSION_MISMATCH,
]);

export class BellowsClient {
  /** Underlying Node net.Socket on TCP sessions (kept for 0.1.x behaviour incl. persistent 'error'
   * listener tests); undefined on WebSocket/custom transports. */
  private socket?: { emit(event: string, ...args: unknown[]): boolean };
  private transport?: Transport;
  private reader: FrameReader = new FrameReader(CONTROL_BODY_MAX);
  private handshakeState: HandshakeState = 'dialing';

  private readonly opts: ClientOptions;
  private readonly options: Required<
    Pick<ClientOptions, 'clientId' | 'connectTimeoutMs' | 'requestTimeoutMs'>
  >;
  private readonly credentials: Pick<ClientOptions, 'token' | 'user' | 'password'>;
  private readonly autoReconnect: boolean;
  private target!: DialTarget;

  /** Negotiated handshake facts; null until WELCOME (and while reconnecting). */
  info: ServerInfo | null = null;

  /** Terminal close promise. With default `autoReconnect: false` this is first link drop or close
   * (exact 0.1.x behaviour). With `autoReconnect: true` resolves only on terminal close (user close,
   * non-retryable close, or exhausted reconnectAttempts). Always resolves, never rejects. */
  readonly closed: Promise<CloseInfo>;
  private onSettled!: (info: CloseInfo) => void;
  private settled = false;

  // ---- aliases (§5, per connection) ---------------------------------------
  private aliases = new Map<string, number>();
  private nextAlias = 1;
  private serverAliases = new Map<number, string>();

  // ---- subscriptions (§6) -------------------------------------------------
  /** Durable user subscriptions eligible for replay (request inboxes NEVER go here). */
  private subs = new Map<number, SubRecord>();
  private handlers = new Map<number, MessageHandler>();
  private nextSid = 1;

  // ---- pump / lifecycle state --------------------------------------------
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
  private dialWaiter?: Deferred<void>;
  private hello?: ReturnType<typeof decodeHello>;
  private connGen = 0;
  private linkDead = false;
  private userClosed = false;
  private lastHandshakeClose?: CloseInfo;
  private wakeReconnectSleep?: () => void;
  private reconnectingInProgress = false;

  // ---- heartbeat (§7) -----------------------------------------------------
  private heartbeatTimer?: ReturnType<typeof setInterval>;
  private lastPongAtMs = 0;
  private lastHeartbeatPingAtMs = 0;

  // ---- listeners ----------------------------------------------------------
  private disconnectListeners: Array<(info: CloseInfo) => void> = [];
  private reconnectingListeners: Array<(info: ReconnectingInfo) => void> = [];
  private reconnectedListeners: Array<() => void> = [];

  private constructor(options: ClientOptions) {
    this.opts = options;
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
    this.autoReconnect = options.autoReconnect ?? false;
    this.closed = new Promise<CloseInfo>((resolve) => {
      // settled exactly once, by finishClose()
      this.onSettled = resolve;
    });
  }

  /** Current high-level connection state (safe for UI indicators). */
  get state(): ConnectionState {
    if (this.settled || this.handshakeState === 'closed') return 'closed';
    if (this.handshakeState === 'open') return 'open';
    if (this.handshakeState === 'reconnecting') return 'reconnecting';
    return 'connecting';
  }

  // -------------------------------------------------------------------------
  // Connect (§4)
  //   connect('127.0.0.1', 4222, opts)      -> TCP on Node entry, ws://host:4225/bwp fallback in browser entry without TCP
  //   connect('ws://host:4225/bwp', opts)   -> WebSocket (ws://, wss://)
  //   connect('wss://host/bwp', opts)       -> WebSocket over TLS (terminating at proxy while bell has no native TLS)
  //   connect('tcp://host:4222', opts)      -> TCP (Node entry)
  //   connect('/bwp', opts)                -> browser relative path resolved against location (https→wss)
  // -------------------------------------------------------------------------
  static async connect(
    host: string,
    port: number,
    options?: ClientOptions,
  ): Promise<BellowsClient>;
  static async connect(url: string, options?: ClientOptions): Promise<BellowsClient>;
  static async connect(
    a: string,
    b?: number | ClientOptions,
    c?: ClientOptions,
  ): Promise<BellowsClient> {
    const opts: ClientOptions = (typeof b === 'number' ? c : b) ?? {};
    const client = new BellowsClient(opts);

    if (typeof b === 'number') {
      if (getTcpFactory() !== null || opts.transportFactory) {
        client.target = { kind: 'tcp', host: a, port: b, label: `${a}:${b}` };
      } else {
        const url = wsUrlFromHostPort(a, b);
        client.target = { kind: 'ws', url, label: url };
      }
    } else if (/^wss?:\/\//i.test(a)) {
      const url = normalizeWsUrl(a);
      client.target = { kind: 'ws', url, label: url };
    } else if (/^tcp:\/\//i.test(a)) {
      const m = a.match(/^tcp:\/\/([^/:]+|\[[^\]]+\])(?::(\d+))?/i);
      if (!m) throw new BellowsError(`invalid tcp:// URL '${a}'`);
      const host = m[1]!.replace(/^\[|\]$/g, '');
      const port = m[2] ? Number(m[2]) : 4222;
      client.target = { kind: 'tcp', host, port, label: `${host}:${port}` };
    } else if (a.startsWith('/')) {
      const loc = (globalThis as unknown as { location?: { href: string; protocol?: string } }).location;
      const base = loc?.href ?? 'http://localhost/';
      const isSecure = loc?.protocol === 'https:' || base.startsWith('https:');
      const url = a.replace(/^\//, '/'); // relative path
      const scheme = isSecure ? 'wss://' : 'ws://';
      const hostPart = base.replace(/^https?:\/\//i, '').split('/')[0]!;
      client.target = { kind: 'ws', url: `${scheme}${hostPart}${url}`, label: `${scheme}${hostPart}${url}` };
    } else {
      // Bare host string with no port arg: TCP :4222 on Node entry, ws://host:4222/bwp in browser.
      if (getTcpFactory() !== null || opts.transportFactory) {
        client.target = { kind: 'tcp', host: a, port: 4222, label: `${a}:4222` };
      } else {
        const url = wsUrlFromHostPort(a, 4222);
        client.target = { kind: 'ws', url, label: url };
      }
    }

    try {
      await client.openSession(false);
    } catch (err) {
      // Initial connect is one attempt (never hangs retrying on `connect()`), and settles closed.
      if (!client.settled) {
        const last = client.lastHandshakeClose ?? { message: err instanceof Error ? err.message : String(err) };
        client.finishClose(last);
      }
      throw err;
    }
    return client;
  }

  private transportFactoryForTarget(): TransportFactory {
    if (this.opts.transportFactory) return this.opts.transportFactory;
    if (this.target.kind === 'ws') {
      return WebSocketTransport.factory(this.target.url, {
        webSocketFactory: this.opts.webSocketFactory,
        protocols: this.opts.wsProtocols ?? ['bwp'],
      });
    }
    const makeTcp = requireTcpFactory();
    return makeTcp(this.target.host, this.target.port);
  }

  /** One dial + HELLO/START/WELCOME (+ replay on reconnect). Rejects on any failure without
   * settling `closed` — caller (`connect` or `reconnectLoop`) owns retry / terminal policy. */
  private async openSession(isReconnect: boolean): Promise<void> {
    const gen = ++this.connGen;
    this.handshakeState = 'awaiting-hello';
    this.linkDead = false;
    this.lastHandshakeClose = undefined;
    this.info = null;
    this.hello = undefined;
    this.reader = new FrameReader(CONTROL_BODY_MAX);
    this.aliases.clear();
    this.nextAlias = 1;
    this.serverAliases.clear();
    this.handlers.clear(); // rebuilt from durable `subs` during replay after WELCOME
    const ready = new Deferred<void>();
    // Mark ready.promise as handled IMMEDIATELY: handleLinkLoss / onCloseFrame can reject it while
    // openSession is still suspended awaiting t.open() — before `await ready.promise` below attaches
    // a consumer. Without this pre-attached branch Node fires a spurious unhandledRejection in that
    // gap (observed in CI live-ws on a background ECONNREFUSED reconnect attempt). The original promise
    // remains rejected, so `await ready.promise` below still receives and propagates the error.
    ready.promise.catch(() => {});
    this.dialWaiter = ready;

    const t = this.transportFactoryForTarget()({
      onData: (chunk) => {
        if (gen !== this.connGen || this.settled) return;
        this.onData(chunk);
      },
      onClose: (info) => {
        if (gen !== this.connGen || this.settled) return;
        this.handleLinkLoss(info, false);
      },
      onError: (err, isProtocolViolation) => {
        if (gen !== this.connGen || this.settled) return;
        if (isProtocolViolation || err instanceof ProtocolViolationError) {
          this.closeWith(CloseReason.PROTOCOL_VIOLATION, err.message);
        } else {
          this.handleLinkLoss({ message: `transport error: ${err.message}` }, false);
        }
      },
    });
    this.transport = t;
    this.socket = (
      t as unknown as { socket?: { emit(e: string, ...a: unknown[]): boolean } }
    ).socket;

    try {
      await this.withDeadline(
        t.open(this.options.connectTimeoutMs),
        this.options.connectTimeoutMs,
        `connect to ${this.target.label}`,
      );
      if (this.settled) throw new ConnectionClosedError();
      // Use captured local `ready` reference: onWelcome may resolve and clear this.dialWaiter
      // before openSession resumes from awaiting t.open().
      await this.withDeadline(
        ready.promise,
        this.options.connectTimeoutMs,
        `handshake WELCOME from ${this.target.label}`,
      );
      if (this.settled) throw new ConnectionClosedError();
      // Initial connect resolves dialWaiter inside onWelcome; for initial connect onReconnected
      // is intentionally NOT fired (replay list was empty — caller runs after connect() returns).
      void isReconnect;
    } catch (err) {
      if (!this.settled) {
        try { t.abort(); } catch { /* ignore */ }
      }
      this.dialWaiter = undefined;
      throw err;
    }
  }

  private async withDeadline<T>(p: Promise<T>, ms: number, what: string): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<never>((_, rej) => {
      timer = setTimeout(() => {
        rej(new RequestTimeoutError(what, ms));
      }, ms);
    });
    try {
      return await Promise.race([p, timeout]);
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  // -------------------------------------------------------------------------
  // The pump: framing/codec errors close with PROTOCOL_VIOLATION; user handler
  // exceptions are isolated inside invokeHandler and never reach this catch.
  // -------------------------------------------------------------------------
  private onData(chunk: Uint8Array): void {
    try {
      this.reader.feed(chunk);
      for (let env = this.reader.next(); env; env = this.reader.next()) {
        if (this.settled) break;
        this.onFrame(env);
      }
    } catch (err) {
      if (this.settled) return;
      this.violation(err instanceof Error ? err.message : String(err));
    }
  }

  private onFrame(env: FrameEnvelope): void {
    // §4: until WELCOME, only HELLO/WELCOME/CLOSE are legal inbound.
    if (this.handshakeState !== 'open') {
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

    switch (env.kind) {
      case FrameKinds.PING: {
        const opaque = FrameReader.body(env).u64();
        try {
          this.writeRaw(encodeFrame(FrameKinds.PONG, encodePingBody(opaque)));
        } catch { /* peer closed before PONG went out */ }
        return;
      }
      case FrameKinds.PONG: {
        // Any valid PONG proves liveness (matches broker route LastPongMs rule, §7).
        this.lastPongAtMs = Date.now();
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
    if (this.handshakeState !== 'awaiting-hello') {
      this.violation('HELLO was not the first bytes the server sent (§4)');
      return;
    }
    const hello = decodeHello(env.body);
    this.hello = hello;
    if (hello.protocolVersion < 1) {
      this.closeWith(CloseReason.VERSION_MISMATCH, `server protocol ${hello.protocolVersion}`);
      return;
    }
    this.reader = new FrameReader(hello.maxPayload + 128);
    this.handshakeState = 'awaiting-welcome';

    // START must arrive within authTimeoutMs — send immediately.
    this.writeRaw(
      encodeFrame(
        FrameKinds.START,
        encodeStart(
          this.options.clientId,
          this.credentials.token,
          this.credentials.user,
          this.credentials.password,
          PROTOCOL_VERSION,
        ),
      ),
    );
  }

  private onWelcome(env: FrameEnvelope): void {
    if (this.handshakeState !== 'awaiting-welcome') {
      this.violation('WELCOME outside handshake');
      return;
    }
    const w = decodeWelcome(env.body);
    const hello = this.hello!;
    this.handshakeState = 'open';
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

    // Replay durable user subscriptions synchronously BEFORE waking dialWaiter / reconnect loop:
    // aliases reset per session, sids and queue groups preserved; REG/SUB frames are written to the
    // transport before any publish the app performs in its onReconnected callback.
    this.replaySubscriptions();
    this.startHeartbeat();

    const d = this.dialWaiter;
    this.dialWaiter = undefined;
    d?.resolve();
  }

  private replaySubscriptions(): void {
    for (const rec of this.subs.values()) {
      if (rec.tailRemaining !== undefined) continue; // tail-unsub in progress — never resurrect
      const subjRef = this.aliasRef(rec.subject);
      const queueRef: Ref | undefined = rec.queue
        ? { mode: RefMode.Inline, subject: rec.queue }
        : undefined;
      this.writeRaw(encodeFrame(FrameKinds.SUB, encodeSub(rec.sid, subjRef, queueRef)));
      this.handlers.set(rec.sid, rec.handler);
    }
  }

  private onCloseFrame(env: FrameEnvelope): void {
    const r = FrameReader.body(env);
    const reason = r.u16();
    r.u16(); // reserved
    const message = r.string();
    const info: CloseInfo = { reason, reasonName: closeReasonName(reason), message };

    if (this.userClosed) {
      this.finishClose(info);
      return;
    }

    if (this.handshakeState !== 'open') {
      // Pre-WELCOME CLOSE (e.g. AUTH_FAILED during initial or reconnect dial): reject handshake
      // promise so initial connect fails immediately, or reconnect loop applies retry policy.
      this.lastHandshakeClose = info;
      const d = this.dialWaiter;
      this.dialWaiter = undefined;
      try { this.transport?.abort(); } catch { /* ignore */ }
      d?.reject(new ServerClosedError(reason, message));
      return;
    }

    // Open session received CLOSE: stop reading after CLOSE (§8) and run normal close/drop path.
    try { this.transport?.close(); } catch { /* ignore */ }
    this.handleLinkLoss(info, false);
  }

  // -------------------------------------------------------------------------
  // Delivery (§6)
  // -------------------------------------------------------------------------
  private onDeliver(frame: ReturnType<typeof decodeDeliver>): void {
    const subject = this.resolveDeliveredSubject(frame);
    if (this.settled) return;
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
      // maxMsgs = 0 (immediate removal, not tail-unsub 1): a one-shot inbox receives no further
      // deliveries, so UNSUB(sid, 1) leaves a dead Tail row on the broker and keeps its sid in
      // Conn._sids forever — ~1024 requests on one long-lived connection would hit MaxSubscriptions.
      // UNSUB(sid, 0) removes both the router row and server sid immediately on each reply.
      try {
        this.writeRaw(encodeFrame(FrameKinds.UNSUB, encodeUnsub(frame.sid, 0)));
      } catch { /* link closed while resolving */ }
      return;
    }

    const rec = this.subs.get(frame.sid);
    const handler = this.handlers.get(frame.sid);
    if (!handler) return; // race with UNSUB: legal, drop

    if (rec && rec.tailRemaining !== undefined) {
      rec.tailRemaining -= 1;
      if (rec.tailRemaining <= 0) {
        this.subs.delete(frame.sid);
        this.handlers.delete(frame.sid);
      }
    }

    this.invokeHandler(handler, msg);
  }

  private invokeHandler(handler: MessageHandler, msg: BellowsMessage): void {
    try {
      const r = handler(msg);
      if (r && typeof (r as Promise<void>).then === 'function') {
        (r as Promise<void>).catch((e) => this.reportHandlerError(e));
      }
    } catch (e) {
      this.reportHandlerError(e);
    }
  }

  private reportHandlerError(err: unknown): void {
    try {
      this.opts.onHandlerError?.(err);
    } catch { /* never let error hook fault pump */ }
  }

  private resolveDeliveredSubject(frame: ReturnType<typeof decodeDeliver>): string {
    if (frame.subject.mode === RefMode.Inline) return frame.subject.inline ?? '';
    const found = this.serverAliases.get(frame.subject.alias);
    if (found === undefined) {
      this.violation(`DELIVER references unknown server alias ${frame.subject.alias}`);
      return '';
    }
    return found;
  }

  // -------------------------------------------------------------------------
  // Public API
  // -------------------------------------------------------------------------

  /** Subscribe with alias-cached subject (a conformant client REGs before SUB).
   * With `autoReconnect: true` active subscriptions replay automatically after reconnect. */
  subscribe(
    subject: string,
    handler: MessageHandler,
    opts: { queue?: string } = {},
  ): Subscription {
    this.assertOpen();
    const sid = this.nextSid++;
    const subjRef = this.aliasRef(subject);
    const queueRef: Ref | undefined = opts.queue
      ? { mode: RefMode.Inline, subject: opts.queue }
      : undefined;
    this.writeRaw(encodeFrame(FrameKinds.SUB, encodeSub(sid, subjRef, queueRef)));
    this.handlers.set(sid, handler);
    this.subs.set(sid, { sid, subject, queue: opts.queue, handler });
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
    if (maxMsgs === 0) {
      this.handlers.delete(sid);
      this.subs.delete(sid);
    } else {
      const rec = this.subs.get(sid);
      if (rec) rec.tailRemaining = maxMsgs; // excluded from reconnect replay while tail drains
    }
  }

  /** Alias hot path: first publish to a subject REGs it, then a 12-byte PUB.
   * While down/reconnecting this THROWS and never queues (at-most-once semantics preserved). */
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

  /** Inbox request/reply: unique inline inbox, first DELIVER settles (§6). In-flight requests
   * reject on connection loss and are never retried automatically. */
  request(
    subject: string,
    payload: Uint8Array = new Uint8Array(0),
    timeoutMs?: number,
  ): Promise<BellowsMessage> {
    this.assertOpen();
    const maxPayload = this.info?.maxPayload;
    if (maxPayload !== undefined && payload.length > maxPayload) {
      throw new ProtocolViolationError(
        `payload ${payload.length} exceeds negotiated maxPayload ${maxPayload}`,
      );
    }
    const deadline = timeoutMs ?? this.options.requestTimeoutMs;
    const inbox = `_INBOX.${randomInboxToken()}`;
    const sid = this.nextSid++;
    const timer = setTimeout(() => {
      const waiter = this.requestWaiters.get(sid);
      if (waiter) {
        this.requestWaiters.delete(sid);
        this.handlers.delete(sid);
        // Clean up the server-side inbox subscription promptly instead of leaking it until link close.
        if (!this.settled && this.handshakeState === 'open') {
          try {
            this.writeRaw(encodeFrame(FrameKinds.UNSUB, encodeUnsub(sid, 0)));
          } catch { /* ignore */ }
        }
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
    d.promise.catch(() => {}); // handled; real await below still observes rejection
    this.pingWaiters.set(opaque, d);
    try {
      this.writeRaw(encodeFrame(FrameKinds.PING, encodePingBody(opaque)));
    } catch (e) {
      this.pingWaiters.delete(opaque);
      throw e;
    }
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

  /** Voluntary clean close (§8): CLOSE frame, then transport close (TCP FIN / WS Close).
   * Cancels any pending reconnect loop immediately. Idempotent. */
  async close(message = ''): Promise<void> {
    if (this.settled) {
      await this.closed;
      return;
    }
    this.userClosed = true;
    this.wakeReconnectSleep?.();
    this.wakeReconnectSleep = undefined;
    if (this.handshakeState === 'open') {
      try {
        this.writeRaw(
          encodeFrame(FrameKinds.CLOSE, encodeCloseBody(CloseReason.NORMAL, message)),
        );
      } catch { /* transport already gone */ }
    }
    this.finishClose({ reason: CloseReason.NORMAL, reasonName: 'NORMAL', message });
    await this.closed;
  }

  /** Lifecycle callbacks (§8). `onDisconnect` keeps its 0.1.x `void` return signature. */
  onDisconnect(fn: (info: CloseInfo) => void): void {
    this.disconnectListeners.push(fn);
  }

  onReconnecting(fn: (info: ReconnectingInfo) => void): () => void {
    this.reconnectingListeners.push(fn);
    return () => {
      const i = this.reconnectingListeners.indexOf(fn);
      if (i >= 0) this.reconnectingListeners.splice(i, 1);
    };
  }

  onReconnected(fn: () => void): () => void {
    this.reconnectedListeners.push(fn);
    return () => {
      const i = this.reconnectedListeners.indexOf(fn);
      if (i >= 0) this.reconnectedListeners.splice(i, 1);
    };
  }

  // -------------------------------------------------------------------------
  // Liveness (§7) — client-driven PING timer measuring PONG age against the
  // advertised HELLO.pingIntervalMs × pingMax budget (bell answers PING; TCP
  // client lanes do not push interval PINGs themselves).
  // -------------------------------------------------------------------------
  private startHeartbeat(): void {
    this.stopHeartbeat();
    this.lastPongAtMs = Date.now();
    this.lastHeartbeatPingAtMs = this.lastPongAtMs;
    if (this.opts.heartbeat === false) return;
    const iv = this.opts.heartbeatIntervalMs ?? this.info?.pingIntervalMs ?? 0;
    if (iv <= 0) return;
    const tickMs = Math.max(50, Math.min(iv, 1000));
    this.heartbeatTimer = setInterval(() => this.heartbeatTick(), tickMs);
    // In Node unref so an idle heartbeat timer never alone holds process exit open.
    (this.heartbeatTimer as unknown as { unref?: () => void }).unref?.();
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
  }

  private heartbeatTick(): void {
    if (this.settled || this.handshakeState !== 'open' || !this.info) return;
    const now = Date.now();
    const iv = this.opts.heartbeatIntervalMs ?? this.info.pingIntervalMs;
    if (iv <= 0) return;
    const budget = this.opts.heartbeatTimeoutMs ?? (iv * Math.max(1, this.info.pingMax));
    const age = now - this.lastPongAtMs;
    if (age > budget) {
      const info: CloseInfo = {
        reason: CloseReason.HEARTBEAT_MISSED,
        reasonName: 'HEARTBEAT_MISSED',
        message: `heartbeat missed: no PONG for ${age} ms (budget ${budget} ms)`,
      };
      try {
        this.transport?.write(
          encodeFrame(FrameKinds.CLOSE, encodeCloseBody(CloseReason.HEARTBEAT_MISSED, info.message!)),
        );
      } catch { /* best effort — peer may be dead */ }
      // forceRetryable=true: a dead-broker timeout is transient infrastructure failure, not a
      // server CLOSE(AUTH_FAILED). With autoReconnect false it finishes closed with reason 10.
      // handleLinkLoss marks linkDead BEFORE aborting the transport so a synchronous 'close'
      // callback from abort() cannot overwrite our HEARTBEAT_MISSED info.
      this.handleLinkLoss(info, true, true);
      return;
    }
    if (now - Math.max(this.lastPongAtMs, this.lastHeartbeatPingAtMs) >= iv) {
      this.lastHeartbeatPingAtMs = now;
      const opaque = this.nextOpaque++;
      try {
        // Direct write without allocating a Deferred per tick — no pingWaiters leak.
        this.transport?.write(encodeFrame(FrameKinds.PING, encodePingBody(opaque)));
      } catch {
        this.handleLinkLoss({ message: 'transport write failed during heartbeat ping' }, false);
      }
    }
  }

  // -------------------------------------------------------------------------
  // Close / link-loss / reconnect orchestration
  // -------------------------------------------------------------------------
  private violation(message: string): void {
    this.closeWith(CloseReason.PROTOCOL_VIOLATION, message);
  }

  private closeWith(reason: number, message: string): void {
    if (this.settled) return;
    try {
      this.writeRaw(encodeFrame(FrameKinds.CLOSE, encodeCloseBody(reason, message)));
    } catch { /* already broken */ }
    // Local protocol closes are never auto-retried (a server sending illegal bytes will again).
    this.finishClose({ reason, reasonName: closeReasonName(reason), message });
  }

  private assertOpen(): void {
    if (this.settled || this.handshakeState !== 'open') {
      throw new ConnectionClosedError(
        this.handshakeState === 'reconnecting' ? 'connection is reconnecting' : 'connection is closed',
      );
    }
  }

  private handleLinkLoss(info: CloseInfo, forceRetryable: boolean, hardAbort = false): void {
    if (this.settled || this.linkDead) return;
    this.linkDead = true;

    if (this.handshakeState !== 'open') {
      // Mid-handshake transport loss: reject dial promise so initial connect or reconnect attempt handles it.
      const d = this.dialWaiter;
      this.dialWaiter = undefined;
      try { this.transport?.abort(); } catch { /* ignore */ }
      d?.reject(new ConnectionClosedError(info.message));
      return;
    }

    this.dropOpenSession(info, forceRetryable, hardAbort);
  }

  private dropOpenSession(info: CloseInfo, forceRetryable: boolean, hardAbort: boolean): void {
    this.stopHeartbeat();

    // linkDead is already true: any synchronous onClose/onError fired during transport teardown
    // is ignored by handleLinkLoss, so `info` (incl. HEARTBEAT_MISSED reason 10) is preserved.
    if (hardAbort) {
      try { this.transport?.abort(); } catch { /* ignore */ }
    } else {
      try { this.transport?.close(); } catch { /* ignore */ }
    }

    const shouldRetry =
      this.autoReconnect &&
      !this.userClosed &&
      !this.settled &&
      (forceRetryable || this.shouldReconnectDecision(info));

    if (!shouldRetry) {
      // Identical to 0.1.x finishClose path (fires disconnect listeners + resolves closed).
      this.finishClose(info);
      return;
    }

    // Transient drop with autoReconnect: clean in-flight state (never retried/queued), keep `subs`.
    const err = new ConnectionClosedError(info.message);
    for (const w of this.requestWaiters.values()) {
      clearTimeout(w.timer);
      w.reject(err);
    }
    this.requestWaiters.clear();
    for (const d of this.pingWaiters.values()) d.reject(err);
    this.pingWaiters.clear();
    this.handlers.clear();
    this.info = null;
    this.handshakeState = 'reconnecting';

    for (const fn of this.disconnectListeners) {
      try { fn(info); } catch { /* isolate listener errors */ }
    }
    void this.runReconnectLoop(info);
  }

  private shouldReconnectDecision(info: CloseInfo): boolean {
    if (this.opts.shouldReconnect) {
      try { return this.opts.shouldReconnect(info); } catch { return false; }
    }
    if (info.reason === undefined) return true; // transport EOF/error
    return !NON_RETRYABLE_REASONS.has(info.reason);
  }

  private async runReconnectLoop(initialCause: CloseInfo): Promise<void> {
    if (this.reconnectingInProgress || this.settled) return;
    this.reconnectingInProgress = true;
    try {
      const baseMs = this.opts.reconnectBackoffMs ?? DEFAULTS.reconnectBackoffMs;
      const maxMs = this.opts.reconnectMaxBackoffMs ?? DEFAULTS.reconnectMaxBackoffMs;
      const maxAttempts = this.opts.reconnectAttempts ?? 0; // 0 = forever (types.ts contract)
      let cause = initialCause;
      let attempt = 0;

      while (!this.settled && !this.userClosed) {
        attempt++;
        const exp = Math.min(attempt - 1, 20);
        const rawDelay = Math.min(maxMs, Math.max(0, baseMs) * 2 ** exp);
        const jittered = Math.round(rawDelay * (0.8 + Math.random() * 0.4));
        const delayMs = Math.max(0, Math.min(maxMs, jittered));

        const infoForListeners: ReconnectingInfo = { attempt, delayMs, cause };
        for (const fn of this.reconnectingListeners) {
          try { fn(infoForListeners); } catch { /* isolate */ }
        }
        try { this.opts.onReconnecting?.(infoForListeners); } catch { /* isolate */ }

        if (delayMs > 0) {
          await this.sleepInterruptible(delayMs);
        }
        if (this.settled || this.userClosed) break;

        try {
          await this.openSession(true);
          if (this.settled || this.userClosed) break;
          // `openSession` resolved via onWelcome which already replayed subscriptions.
          try { this.opts.onReconnected?.(); } catch { /* isolate user hook */ }
          for (const fn of this.reconnectedListeners) {
            try { fn(); } catch { /* isolate user hook */ }
          }
          return;
        } catch (err) {
          if (this.settled || this.userClosed) break;
          const lastInfo: CloseInfo = this.lastHandshakeClose ?? {
            message: err instanceof Error ? err.message : String(err),
          };
          const retryable = this.shouldReconnectDecision(lastInfo);
          const exhausted = maxAttempts > 0 && attempt >= maxAttempts;
          if (!retryable || exhausted) {
            // Terminal failure: settles `closed` with the last close info (e.g. AUTH_FAILED).
            this.finishClose(lastInfo);
            return;
          }
          cause = lastInfo;
        }
      }

      if (!this.settled && (this.userClosed || this.autoReconnect)) {
        this.finishClose({ reason: CloseReason.NORMAL, reasonName: 'NORMAL', message: '' });
      }
    } finally {
      this.reconnectingInProgress = false;
    }
  }

  private sleepInterruptible(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      let done = false;
      const finish = (): void => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        this.wakeReconnectSleep = undefined;
        resolve();
      };
      const timer = setTimeout(finish, ms);
      this.wakeReconnectSleep = finish;
    });
  }

  private finishClose(info: CloseInfo): void {
    if (this.settled) return;
    this.settled = true;
    this.handshakeState = 'closed';
    this.stopHeartbeat();
    this.wakeReconnectSleep?.();
    this.wakeReconnectSleep = undefined;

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

    // transport.close() is TCP end() / WS Close — never destroy(), so CLOSE bytes flush before FIN.
    try {
      this.transport?.close();
    } catch {
      /* already torn down */
    }
    this.onSettled(info);
    for (const fn of this.disconnectListeners) {
      try { fn(info); } catch { /* isolate listener errors */ }
    }
  }

  // Alias registry (§5): bindings immutable per connection; alias-0 loud failure.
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

  private writeRaw(frame: Uint8Array): void {
    if (this.settled || !this.transport) throw new ConnectionClosedError();
    this.transport.write(frame);
  }
}
