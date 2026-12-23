# bellows-ts

TypeScript client for [Bellows](https://github.com/patrikpop10/bellows) — the
NATS-comparable messaging broker — speaking **BWP** natively (Bellows Wire
Protocol, `docs/PROTOCOL.md` in the broker repo).

Runs in **browsers** (native `WebSocket` over BWP's RFC 6455 transport), **Node.js ≥ 20**
(TCP via `node:net` on TCP; built-in global `WebSocket` on Node ≥ 22.4, or `webSocketFactory` on
Node 20) and **Bun** — with **zero runtime dependencies** and no native addons.

Same semantics as the broker's C# client: subjects with `*` / `>` wildcards, queue
groups, inbox request/reply, at-most-once fan-out, alias-cached publishes (once a
subject is `REG`'d, publishing is a 12-byte fixed prefix + payload).

## Status (0.2.0)

| Layer | State |
|---|---|
| Wire codecs (START/REG/SUB/UNSUB/PUB/PING/CLOSE + HELLO/WELCOME/DELIVER decode) | ✅ byte-exact vs spec §12 golden vectors |
| Framing (byte-stream reassembly, §9 bounds, OPTIONAL skip rule) | ✅ arbitrary TCP/WS chunking handled |
| Client: handshake (§4), sub/unsub (§6), alias-cached publish, inbox request/reply, PING/PONG echo, close (§8) | ✅ |
| **WebSocket transport** (`ws://` / `wss://` / relative `/bwp` URLs; browser-safe ESM) | ✅ native `bell --ws-port` (PROTOCOL.md §13) |
| **Auto-reconnect + subscription replay** (`autoReconnect: true`) | ✅ sid- and queue-stable replay after `WELCOME`, `REG` aliases rebuilt per session |
| **Client-side dead-server detection** (§7 PONG-latency rule) | ✅ client-driven `PING` timer measuring `PONG` age against `pingIntervalMs × pingMax` |
| MPUB | — `CAP_MPUB` body is undefined in protocol v0 |

## Install / import paths

- From GitHub as an npm git dependency (`ab77add` and later are on `main`): `npm install github:patrikpop10/bellows-ts`
  — `prepare` builds `dist`. Note npm 12 script gating (`allowScripts`) can block `prepare` unless approved.
- From a clone (`npm install && npm run build && npm pack`) or a `file:vendor/bellows-ts-0.2.0.tgz` packed tarball
  (this is what `bellows-draw` vendors).

- `import { BellowsClient } from 'bellows-ts'` — package `exports` picks `browser.js` in browser
  bundlers (Vite/webpack `browser` condition) and `index.js` in Node/Bun (`node` / default condition).
- `import { BellowsClient } from 'bellows-ts/browser'` — explicit browser-only entry (module graph has
  zero `node:*` imports).
- `import { BellowsClient } from 'bellows-ts/node'` — explicit Node TCP + WebSocket entry.

## Quick start — Node / Bun (TCP)

Start a broker: `bell serve --port 4222` (and optionally `--ws-port 4225`).

```ts
import { BellowsClient } from 'bellows-ts';

const client = await BellowsClient.connect('127.0.0.1', 4222, { token: 'optional-broker-token' });

const sub = client.subscribe('orders.created', (msg) => {
  console.log(`${msg.subject}: ${new TextDecoder().decode(msg.payload)}`);
});

client.publish('orders.created', new TextEncoder().encode('order-42'));

const answer = await client.request('billing.charge',
  new TextEncoder().encode('amount=9')); // inbox + timeout built in

await client.close();
```

## Quick start — Browser over WebSocket (no relay)

Start `bell` with its native WebSocket lane enabled. Native `--ws-port` ships in **`bell` release `v0.2.0`** on
GitHub Releases — the `install.sh` one-liner installs `v0.2.0` by default (`releases/latest` today), and
`bell update` upgrades older `0.1.x` installs:

```bash
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install.sh | bash
bell serve --port 4222 --ws-port 4225 --token my-token
```

In a browser app (Vite / webpack / any ESM bundler):

```ts
import { BellowsClient } from 'bellows-ts';

// Native browser WebSocket — BWP frames inside RFC 6455 binary messages to bell --ws-port.
// Pass `token` via START.token (browser WebSocket cannot set custom HTTP headers).
const client = await BellowsClient.connect('ws://127.0.0.1:4225/bwp', {
  token: 'my-token',
  autoReconnect: true,
});

client.subscribe('chat.room.>', (msg) => {
  console.log(msg.subject, new TextDecoder().decode(msg.payload));
});
client.publish('chat.room.1', new TextEncoder().encode('hello from browser'));

// Behind an HTTPS reverse proxy serving /bwp on the same origin:
//   const client = await BellowsClient.connect('/bwp', { autoReconnect: true });
// Relative paths resolve against location.href and map https: -> wss:, http: -> ws:.
```

URL forms accepted by `BellowsClient.connect`:

| Call | Transport chosen |
|---|---|
| `connect('host', port, opts)` | TCP on Node/Bun entry; in pure browser bundle (no TCP transport) maps to `ws://host:port/bwp` |
| `connect('ws://host:4225/bwp', opts)` / `wss://…` | WebSocket. Bare origin `ws://host:4225` (no path) defaults to `/bwp` to match `bell`'s default `WsPath`; explicit paths (including trailing `/`) are preserved |
| `connect('tcp://host:4222', opts)` | TCP (Node/Bun entry only) |
| `connect('/bwp', opts)` | WebSocket URL resolved relative to `location.href` (`https` → `wss`) |

`wss://` terminates TLS at a reverse proxy (Caddy/nginx) forwarding `Upgrade`/`Connection` headers to
`bell`'s `--ws-port`, because `bell` does not have native TLS yet (`docs/PROTOCOL.md` §13, `OPS.md`).

### WebSocket on Node 20

Node 20 has no built-in global `WebSocket` (global `WebSocket` is stable from Node 22.4; Bun has it built in).
On Node 20 pass `webSocketFactory` using any `WebSocket` implementation (e.g. `ws` package, which you install yourself):

```ts
import WebSocket from 'ws';
const client = await BellowsClient.connect('ws://127.0.0.1:4225/bwp', {
  webSocketFactory: (url, protocols) => new WebSocket(url, protocols) as unknown as WebSocket,
});
```
(Or simply `new WebSocket(url, protocols)` — `WebSocketLike` matches both browser `WebSocket` and `ws`.)

## Auto-reconnect, lifecycle & liveness semantics

Default behavior is **unchanged from 0.1.x**: `autoReconnect` defaults to `false`. On first link loss or
server `CLOSE`, `client.closed` resolves with `CloseInfo`, subsequent `publish` calls throw
`ConnectionClosedError`, and nothing is queued.

With `autoReconnect: true`:

| Aspect | Behaviour |
|---|---|
| Subscriptions (`subscribe`) | Replayed after `WELCOME` with the **same `sid`** and **same queue group**; `REG` aliases rebuilt from alias `1` on the new connection before `SUB` frames |
| Replay vs `onReconnected` ordering | All replay `REG`/`SUB` frames are written to the transport **before** `onReconnected` callbacks run, so `publish` inside `onReconnected` cannot precede replayed subscriptions |
| `closed` promise | Resolves **only on terminal close**: user `close()`, non-retryable `CLOSE` (e.g. `AUTH_FAILED`), or exhausted `reconnectAttempts` (when `reconnectAttempts > 0`; default `0` = forever). With `autoReconnect: false` this is unchanged (resolves on first drop) |
| Transient lifecycle events | `onDisconnect(fn)` (`void` return, as before), `onReconnecting(fn)` / option (`{ attempt, delayMs, cause }`), `onReconnected(fn)` / option `onReconnected`. `client.state` is `'connecting' \| 'open' \| 'reconnecting' \| 'closed'` |
| Publishes while down | **Throw `ConnectionClosedError` immediately and are never queued** (at-most-once preserved) |
| In-flight `request()` at drop | Rejected promptly and **never retried** (retrying could duplicate side effects). Subscriptions never include transient request inbox `SUB`s |
| Fatal `CLOSE` reasons | `NORMAL(0)`, `AUTH_FAILED(2)`, `AUTH_TIMEOUT(3)`, `PROTOCOL_VIOLATION(4)`, `BAD_FRAME(5)`, `UNKNOWN_KIND(6)`, `PAYLOAD_TOO_BIG(7)`, `MAX_SUBSCRIPTIONS(9)`, `MAX_ALIASES(11)`, `BAD_ALIAS(12)`, `DUPLICATE_SID(13)`, `VERSION_MISMATCH(14)` are **non-retryable** by default — they fail fast rather than hot-looping on bad credentials or protocol bugs. Retryable: transport EOF/error, `SHUTDOWN(1)`, `SLOW_CONSUMER(8)`, `HEARTBEAT_MISSED(10)`. Override with `shouldReconnect` |
| Backoff | `reconnectBackoffMs` (default 50 ms) doubling per failed attempt capped at `reconnectMaxBackoffMs` (default 2000 ms) with ±20% jitter. `reconnectAttempts: 0` = retry forever until `close()`; `close()` during backoff cancels retry immediately |
| Local protocol violation | Closes terminally with `CLOSE(PROTOCOL_VIOLATION)` and never auto-reconnects |
| User handler errors | A throwing or rejecting `subscribe` handler is reported to `onHandlerError` and **never** closes the link or produces an unhandled rejection |

### Dead-server detection (`heartbeat`, §7)

`bell` answers client `PING` with `PONG`, and (like TCP client lanes) does not send periodic `PING` to BWP
clients — so `bellows-ts` runs its own client-side timer starting after `WELCOME`:

- Interval: `heartbeatIntervalMs` override if given, else `HELLO.pingIntervalMs` (default 5000 ms).
  Disabled by `heartbeat: false` or `pingIntervalMs === 0` (or `heartbeatIntervalMs: 0`).
- Budget: `heartbeatTimeoutMs` override if given, else `interval × max(1, pingMax)` (default 15 000 ms).
- If PONG age exceeds the budget, client sends best-effort `CLOSE(HEARTBEAT_MISSED=10)` and aborts the link:
  `closed` resolves with `{ reason: 10, reasonName: 'HEARTBEAT_MISSED' }` when `autoReconnect` is off, or the
  reconnect loop starts when `autoReconnect` is on (`onReconnecting` `cause.reason === 10`).
- Inbound server `PING` is always answered with an exact-opaque `PONG`.

## Protocol discipline notes

- **Handlers run on the pump / WS message callback.** Don't block them; payloads are copied out of the
  frame buffer before the handler runs, so no copy-before-await dance is needed.
- **Aliases are per-connection and per-direction.** Client→server `REG` aliases are rebuilt on reconnect;
  server→client `REG` aliases are resolved per connection. Client→server replay re-REGs cleanly.
- **Request inbox hygiene:** `request()` uses per-call inline inbox `SUB` and sends `UNSUB(sid, 0)` (immediate
  removal) once the reply arrives — so long-lived connections never accumulate dead inbox subscriptions
  into `MaxSubscriptions` (tested with 1,500 sequential requests against default `MaxSubscriptions = 1024`).
  Timed-out requests also clean up with `UNSUB(sid, 0)`. Successive `request()`s are never replayed on reconnect.
- **WebSocket stream & batching:** BWP over WS is a byte stream (PROTOCOL.md §13). Incoming frames are
  reassembled across arbitrary WS message boundaries. Outgoing same-tick `write` calls on WebSocket are
  coalesced into one Binary WS message per microtask (capped at 64 KiB staged bytes, and flushed synchronously
  before WS close so `close()` never drops a queued `CLOSE`) — avoids Nagle + delayed-ACK stalls on runtimes
  without `TCP_NODELAY` (e.g. Node's built-in undici WebSocket: measured 1,500 sequential WS requests drop from
  ~66 s to ~0.3 s). TCP connections explicitly enable `setNoDelay(true)`.
- **Runtime byte types:** TypeScript types are `Uint8Array` throughout. On Node/Bun codec outputs are real
  `Buffer` instances at runtime (preserving `.toString('utf8')` and `Buffer.isBuffer` behaviour); in browsers
  they are plain `Uint8Array`. All `Uint8Array` inputs (including `Buffer`) are accepted by `publish`/`request`.

## Testing

```bash
npm test          # offline unit + mock integration (Vitest, Node) — no broker process needed
bun test          # the exact same offline suite under Bun (matches *.test.ts only)

# Live suites (separate dirs/extensions so default suites never pick them up):
npm run test:live       # tests-live/*.live.ts against real `bell serve` processes
npm run test:browser    # e2e/*.pw.mjs real Chromium (Playwright) against real `bell --ws-port`
npm run test:package    # npm pack tarball + strict NodeNext & DOM-only (types:[]) tsc checks + ESM import
```

Live & browser scripts find `bell` via (in priority order):
1. `BELL_BIN` — path to a built NativeAOT `bell` binary (or `BELL_DLL` path to `Bellows.Cli.dll` run via `dotnet`).
2. Sibling checkout `../bellows` (override with `BELLOW_REPO_DIR=/path/to/bellows`) — its built Release
   `Bellows.Cli.dll` (harness runs `dotnet build` if missing).

Cross-version test overrides: `OLD_BELL_BIN` (e.g. a released `bell v0.1.4` binary for old↔new TCP
auto-reconnect checks) and `OLD_BTS_TGZ` (vendored `bellows-ts-0.1.0.tgz` path for old-client ↔ new-broker check).

For local Playwright browser runs without writing outside the repo, install browsers into
`node_modules` and point Playwright there:
`PLAYWRIGHT_BROWSERS_PATH=0 npx playwright install chromium` then run with `PLAYWRIGHT_BROWSERS_PATH=0 npm run test:browser`.
In CI `npx playwright install --with-deps chromium` uses the standard cache.

## Layout

```
src/wire/constants.ts        frame kinds, close reasons, caps, flags (spec §1–§3)
src/wire/io.ts               bounds-checked ByteReader / growable ByteWriter (Uint8Array + DataView)
src/wire/frame.ts            envelope encode/decode + stream FrameReader
src/wire/frames.ts           per-frame codecs (encode + decode)
src/bytes.ts                 globalThis.Buffer-aware copy helper (Node parity, browser zero-polyfill)
src/transport.ts             Transport / TransportFactory seam + WebSocketLike structural type
src/transports/websocket.ts  browser/Bun/Node WebSocket transport (pure TS, same-tick coalescing)
src/transports/node-tcp.ts   Node node:net transport (persistent 'error' listener, registered by Node entry)
src/client-core.ts           transport-agnostic BellowsClient (no node:* imports)
src/client.ts                Node client module (registers TCP factory, re-exports BellowsClient)
src/browser.ts               browser entry (no node:* in its static module graph)
src/index.ts                 default Node entry; src/node.ts = explicit ./node entry
tests/                       offline tests (Vitest + Bun) — includes untouched 0.1.x golden & TCP tests
tests-live/                  *.live.ts against real `bell` processes (explicit script only)
e2e/                         *.pw.mjs real Chromium tests against packed tarball + real `bell` (Playwright only)
scripts/                     package-compat-check.mjs, clean-dts.mjs
```
