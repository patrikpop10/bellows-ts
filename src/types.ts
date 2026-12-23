/** Public types — mirrors src/Bellows.Client/Types.cs in the broker repo. */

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

/** Server handshake facts, learned from HELLO + WELCOME (§3/§4). */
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
  /** Whole-handshake deadline (TCP + HELLO + START + WELCOME). */
  connectTimeoutMs?: number;
  /** Per-request reply deadline. */
  requestTimeoutMs?: number;
  /** 0 = retry forever until close(). Publishes attempted while down throw. */
  reconnectAttempts?: number;
  reconnectBackoffMs?: number;
  reconnectMaxBackoffMs?: number;
  onReconnected?: () => void;
}

export interface Subscription {
  sid: number;
  subject: string;
  queue?: string;
  unsubscribe(maxMsgs?: number): void;
}
