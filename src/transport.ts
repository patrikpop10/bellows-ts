/**
 * Transport seam for BellowsClient: BWP is a byte stream, so transports only move
 * bytes and report lifecycle. `client-core.ts` and `websocket.ts` import ZERO node:*
 * modules — browser entry graphs stay pure; Node TCP transport lives behind its
 * own module registered by the Node entry (`bellows-ts` default / `bellows-ts/node`).
 */
import { BellowsError } from './errors.js';

/** Minimal structural WebSocket interface — compatible with browser WebSocket and npm `ws`
 * without requiring `lib: ["DOM"]` or `@types/node`.
 * Event handler properties accept `any` parameter and `| null` so both DOM's
 * `((this: WebSocket, ev: Event) => any) | null` and fakes' handlers satisfy `strictFunctionTypes`
 * without requiring DOM lib or @types/node. */
export interface WebSocketLike {
  binaryType: string;
  readonly readyState: number;
  readonly protocol?: string;
  onopen?: ((ev?: any) => void) | null;
  onmessage?: ((ev: any) => void) | null;
  onclose?: ((ev?: any) => void) | null;
  onerror?: ((ev?: any) => void) | null;
  send(data: Uint8Array): void;
  close(code?: number, reason?: string): void;
}

export interface Transport {
  /** Resolves once the underlying link is open (TCP connected / WS OPEN), rejects on
   * error, close or connect timeout. Event handlers were attached at construction so
   * HELLO cannot arrive before they are wired. */
  open(connectTimeoutMs: number): Promise<void>;
  /** Send stream bytes (must preserve call order). Throws if transport is closed. */
  write(bytes: Uint8Array): void;
  /** Graceful close: flush queued bytes/frames then half-close / send WS Close. */
  close(): void;
  /** Immediate teardown (used on dead-server heartbeat timeout and connect timeout). */
  abort(): void;
}

export interface TransportHandlers {
  onData(chunk: Uint8Array): void;
  onClose(info: { message: string }): void;
  onError(err: Error, isProtocolViolation?: boolean): void;
}

/** Synchronous factory producing an unopened Transport with all event handlers wired. */
export type TransportFactory = (handlers: TransportHandlers) => Transport;

let tcpFactory: ((host: string, port: number) => TransportFactory) | null = null;

export function registerTcpFactory(factory: (host: string, port: number) => TransportFactory): void {
  tcpFactory = factory;
}

export function getTcpFactory(): ((host: string, port: number) => TransportFactory) | null {
  return tcpFactory;
}

export function requireTcpFactory(): (host: string, port: number) => TransportFactory {
  const f = tcpFactory;
  if (!f) {
    throw new BellowsError(
      'TCP transport is only bundled in the Node entry — import from "bellows-ts" (or "bellows-ts/node") for TCP, or pass a ws:// URL in browsers',
    );
  }
  return f;
}
