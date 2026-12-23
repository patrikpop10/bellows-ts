/** Public types — mirrors src/Bellows.Client/Types.cs in the broker repo. */

import type { TransportFactory, WebSocketLike } from './transport.js';

export interface CloseInfo {
  reason?: number;
  reasonName?: string;
  message?: string;
}

export interface ReconnectingInfo {
  attempt: number;
  delayMs: number;
  cause: CloseInfo;
}

export type ConnectionState = 'connecting' | 'open' | 'reconnecting' | 'closed';

/** A delivered message. The payload is always a copy — the handler owns it
 * (the pump may recycle the frame buffer behind it). */
export interface BellowsMessage {
  sid: number;
  subject: string;
  /** Reply-to inbox if the publisher set one (request/reply); undefined otherwise. */
  replyTo?: string;
  payload: Uint8Array;
}

export type MessageHandler = (msg: BellowsMessage) => void | Promise<void>;

/** Server handshake facts, learned from HELLO + WELCOME (§3/§4). Exact 10-field shape. */
export interface ServerInfo {
  serverId: string;
  protocolVersion: number;
  caps: number; // HELLO.caps (advertised)
  grantedCaps: number; // WELCOME.grantedCaps (what this session got)
  maxPayload: number;
  pingIntervalMs: number;
  pingMax: number;
  aliasMax: number;
  connId: bigint;
  serverTimeMs: bigint;
}

export interface ClientOptions {
  clientId?: string;
  token?: string;
  user?: string;
  password?: string;
  /** Whole-handshake deadline (link open + HELLO + START + WELCOME). */
  connectTimeoutMs?: number;
  /** Per-request reply deadline. */
  requestTimeoutMs?: number;
  /** Auto-reconnect on connection loss. DEFAULT FALSE — default keeps historical loud-failure
   * semantics (`closed` resolves on first link drop, publishes while down throw and are never queued).
   * When `true`, active subscriptions (`subscribe`) are replayed sid- and queue-stably after WELCOME
   * on every reconnect, `closed` resolves only on TERMINAL close (user `close()`, non-retryable close
   * such as AUTH_FAILED, or `reconnectAttempts` exhausted), and transient drops are signalled through
   * `onDisconnect` / `onReconnecting` / `onReconnected`. In-flight requests at the moment of loss
   * reject and are NEVER auto-retried (side effects could duplicate); `publish`/`subscribe`/`request`
   * called while down throw `ConnectionClosedError` immediately. */
  autoReconnect?: boolean;
  /** 0 (default) = retry forever until `close()` when `autoReconnect` is true; N > 0 = give up
   * after N dial attempts per outage. */
  reconnectAttempts?: number;
  /** Base reconnect backoff in ms (default 50; ×2 per failed attempt capped at max, ±20% jitter). */
  reconnectBackoffMs?: number;
  reconnectMaxBackoffMs?: number;
  /** Called after WELCOME and full subscription replay on a successful reconnect. */
  onReconnected?: () => void;
  /** Called before each reconnect dial attempt with scheduled backoff delay. */
  onReconnecting?: (info: ReconnectingInfo) => void;
  /** Override default retryable-close policy. Non-retryable by default: CLOSE reasons
   * NORMAL(0), AUTH_FAILED(2), AUTH_TIMEOUT(3), PROTOCOL_VIOLATION(4), BAD_FRAME(5),
   * UNKNOWN_KIND(6), PAYLOAD_TOO_BIG(7), MAX_SUBSCRIPTIONS(9), MAX_ALIASES(11), BAD_ALIAS(12),
   * DUPLICATE_SID(13), VERSION_MISMATCH(14) and local protocol closes. Retryable: transport
   * EOF/error, SHUTDOWN(1), SLOW_CONSUMER(8), HEARTBEAT_MISSED(10). */
  shouldReconnect?: (info: CloseInfo) => boolean;
  /** Client-driven dead-server detection per §7 (default true). Starts only after WELCOME;
   * disabled if server advertises pingIntervalMs === 0 or heartbeat: false. Sends periodic
   * BWP PING and closes (and reconnects if autoReconnect) when PONG age exceeds
   * pingIntervalMs × max(1, pingMax). */
  heartbeat?: boolean;
  /** Optional override of client PING interval in ms (default: server-advertised HELLO.pingIntervalMs).
   * `0` disables timer heartbeats (same as pingIntervalMs=0). */
  heartbeatIntervalMs?: number;
  /** Optional override of dead-server PONG-age budget in ms (default: pingIntervalMs × max(1, pingMax)
   * using effective interval). Must be > heartbeatIntervalMs in practice to avoid false positives. */
  heartbeatTimeoutMs?: number;
  /** Handler-thrown errors are isolated from protocol state: a throwing or rejecting user
   * `subscribe` callback does NOT close the connection as a protocol violation; reported here. */
  onHandlerError?: (err: unknown) => void;
  /** Custom WebSocket factory (browser WebSocket / Node 20 via `ws` package / tests). When
   * omitted, uses `globalThis.WebSocket`. */
  webSocketFactory?: (url: string, protocols?: string | string[]) => WebSocketLike;
  /** Subprotocol(s) requested on WebSocket (default `['bwp']`; pass `[]` for none). */
  wsProtocols?: string | string[];
  /** Advanced/testing override for the entire transport factory (custom transports). */
  transportFactory?: TransportFactory;
}

export interface Subscription {
  sid: number;
  subject: string;
  queue?: string;
  unsubscribe(maxMsgs?: number): void;
}
