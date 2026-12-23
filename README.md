# bellows-ts

TypeScript client for [Bellows](https://github.com/patrikpop10/bellows) — the
NATS-comparable messaging broker — speaking **BWP** natively (Bellows Wire
Protocol, `docs/PROTOCOL.md` in the broker repo). Runs under **Node.js ≥ 20 and
Bun** unchanged: only `node:net` / `node:crypto` / `Buffer`, no native deps.

Same semantics as the broker's C# client: subjects with `*` / `>` wildcards,
queue groups, inbox request/reply, at-most-once, alias-cached publishes — once
a subject is `REG`'d, publishing is a 12-byte fixed prefix + payload.

## Status

| Layer | State |
|---|---|
| Wire codecs (START/REG/SUB/UNSUB/PUB/PING/CLOSE + HELLO/WELCOME/DELIVER decode) | ✅ byte-exact vs the spec's §12 golden vectors |
| Framing (stream reassembly, §9 bounds, OPTIONAL skip rule) | ✅ |
| Client: handshake (§4), sub/unsub (§6), alias-cached publish, inbox request/reply, PING/PONG echo, close (§8) | ✅ |
| Live tests against golden-frame mock server | ✅ |
| Auto-reconnect + subscription replay (C# has it) | 🚧 deliberate TODO |
| Client-side dead-server detection (§7 PONG-latency rule) | 🚧 TODO |
| MPUB | — CAP_MPUB body is undefined in protocol v0 |

The scaffold philosophy matches the broker repo's: **loud failures** — protocol
violations, alias-0, oversized strings and oversized frames all throw or close
with a reason; nothing is silently dropped-then-queued. Publishes while the
link is down throw (`ConnectionClosedError`) by design.

## Quick start

```ts
import { BellowsClient } from 'bellows-ts';

const client = await BellowsClient.connect('127.0.0.1', 4222);

const sub = client.subscribe('orders.created', (msg) => {
  console.log(`${msg.subject}: ${new TextDecoder().decode(msg.payload)}`);
});

client.publish('orders.created', new TextEncoder().encode('order-42'));

const answer = await client.request('billing.charge',
  new TextEncoder().encode('amount=9')); // inbox + timeout built in

await client.close();
```

```bash
npm test        # vitest (golden vectors + live mock-server integration)
bun test        # same suite under Bun's runner (auto-maps the vitest imports)
```

## Notes carried over from the broker's protocol discipline

- **Handlers run on the pump.** Delivery callbacks are invoked synchronously
  from the socket-read loop (like the C# client) — a blocking handler stalls
  the whole connection. Payloads are copied out of the frame buffer before the
  handler runs, so no copy-before-await dance is needed.
- **Aliases are per-connection.** On a future reconnect, all `REG` bindings
  must be replayed — this is why auto-reconnect and the alias registry share
  one TODO.
- **Reply refs echo exactly.** An inline reply stays inline end-to-end;
  request/reply uses per-call inline inboxes (`_INBOX.<random>`), the spec's
  one-shot escape hatch.

## Layout

```
src/wire/constants.ts   frame kinds, close reasons, caps, flags (spec §1–§3)
src/wire/io.ts          bounds-checked ByteReader / growable ByteWriter
src/wire/frame.ts       envelope encode/decode + stream FrameReader
src/wire/frames.ts      per-frame codecs (encode + decode)
src/client.ts           BellowsClient: dial/handshake/pump/pub/sub/request
tests/goldens.test.ts   §12 golden vectors — one corpus, three consumers
tests/integration.test.ts  live TCP against a mock server speaking the goldens
```
