/**
 * bellows-ts — TypeScript client for the Bellows messaging broker over BWP.
 * Works under Node.js ≥ 20 and Bun.
 */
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
  MessageHandler,
  ServerInfo,
  Subscription,
} from './types.js';
export {
  Caps,
  CloseReason,
  closeReasonName,
  FLAG_OPTIONAL,
  FrameKinds,
  PROTOCOL_VERSION,
  RefMode,
} from './wire/constants.js';
