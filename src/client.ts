/**
 * Node-oriented entry module (`bellows-ts` default and direct `src/client.js` imports in Node).
 * Registers the Node TCP transport (`node:net`) then re-exports the transport-agnostic client.
 * Browser code should import `bellows-ts/browser` (or `bellows-ts`, which resolves via the
 * package.json `browser` export condition to `browser.js` -> `client-core.js`).
 */
import './transports/node-tcp.js';
export { BellowsClient, DEFAULTS } from './client-core.js';
export type { CloseInfo } from './client-core.js';
