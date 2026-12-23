/**
 * bellows-ts browser entry (pure ESM, zero node:* imports in its static module graph).
 * Uses WebSocket transport only — no Node TCP `node:net` module is imported here.
 * Import `bellows-ts` in a browser bundler (picks `browser` export condition) or
 * explicitly from `bellows-ts/browser`.
 */
export { BellowsClient, DEFAULTS } from './client-core.js';
export type { CloseInfo } from './client-core.js';
export {
  BellowsError,
  ConnectionClosedError,
  ProtocolViolationError,
  RequestTimeoutError,
  ServerClosedError,
} from './errors.js';
export type {
  BellowsMessage,
  ClientOptions,
  ConnectionState,
  MessageHandler,
  ReconnectingInfo,
  ServerInfo,
  Subscription,
} from './types.js';
export type {
  Transport,
  TransportFactory,
  TransportHandlers,
  WebSocketLike,
} from './transport.js';
export { WebSocketTransport } from './transports/websocket.js';
export {
  Caps,
  CloseReason,
  closeReasonName,
  FLAG_OPTIONAL,
  FrameKinds,
  PROTOCOL_VERSION,
  RefMode,
} from './wire/constants.js';
