/**
 * bellows-ts — TypeScript client for the Bellows messaging broker over BWP.
 * Default Node/Bun entry (TCP + WebSocket). Browser bundlers pick `browser.ts`
 * automatically via package.json `exports` condition `browser`; explicit subpaths
 * `bellows-ts/browser` and `bellows-ts/node` are also exported.
 */
// Registers the Node TCP transport factory before BellowsClient is used.
import './transports/node-tcp.js';

export { BellowsClient, DEFAULTS } from './client.js';
export type { CloseInfo } from './client.js';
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
