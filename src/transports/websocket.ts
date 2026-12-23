/**
 * WebSocket transport for BellowsClient — works in browsers (native `WebSocket`),
 * Bun, Node ≥ 22.4 (built-in global `WebSocket`) and on Node 20 via
 * `ClientOptions.webSocketFactory` (e.g. `(url, protocols) => new (require('ws'))(url, protocols)`).
 *
 * Browser module graph: pure TypeScript, zero `node:*` imports, zero `Buffer` globals.
 *
 * BWP is a byte stream carried in WebSocket Binary messages (PROTOCOL.md §13): we set
 * `binaryType = 'arraybuffer'` synchronously so `message` events deliver ArrayBuffers
 * synchronously in order, and feed chunks into BWP's `FrameReader` which handles
 * arbitrary BWP frame fragmentation/coalescing across WS messages.
 */
import { BellowsError, ConnectionClosedError, ProtocolViolationError, RequestTimeoutError } from '../errors.js';
import type { Transport, TransportFactory, TransportHandlers, WebSocketLike } from '../transport.js';

const WS_OPEN = 1;
const WS_CLOSED = 3;

export interface WebSocketTransportOptions {
  webSocketFactory?: (url: string, protocols?: string | string[]) => WebSocketLike;
  protocols?: string | string[];
}

export class WebSocketTransport implements Transport {
  private openDone = false;
  private closedFlag = false;
  private abortFlag = false;
  private blobChain: Promise<void> = Promise.resolve();

  private constructor(
    private readonly ws: WebSocketLike,
    private readonly handlers: TransportHandlers,
  ) {}

  static factory(
    url: string,
    options: WebSocketTransportOptions = {},
  ): TransportFactory {
    const factory = WebSocketTransport.resolveFactory(options);
    return (handlers) => {
      const ws = factory(url, options.protocols);
      // Set synchronously so first message is an ArrayBuffer, never an async Blob.
      ws.binaryType = 'arraybuffer';
      return new WebSocketTransport(ws, handlers);
    };
  }

  private static resolveFactory(
    options: WebSocketTransportOptions,
  ): (url: string, protocols?: string | string[]) => WebSocketLike {
    if (options.webSocketFactory) return options.webSocketFactory;
    const Ctor = (
      globalThis as unknown as {
        WebSocket?: new (url: string, protocols?: string | string[]) => WebSocketLike;
      }
    ).WebSocket;
    if (typeof Ctor === 'function') {
      return (url, protocols) => new Ctor(url, protocols);
    }
    throw new BellowsError(
      'WebSocket is not a global in this runtime (Node 20 has no built-in global WebSocket): pass ClientOptions.webSocketFactory (e.g. ws package)',
    );
  }

  open(connectTimeoutMs: number): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      if (this.openDone) {
        if (this.ws.readyState === WS_OPEN) resolve();
        else reject(new ConnectionClosedError('transport already closed'));
        return;
      }

      const timer = setTimeout(() => {
        if (this.openDone) return;
        this.openDone = true;
        this.closedFlag = true;
        try { this.ws.close(1000, 'connect timeout'); } catch { /* ignore */ }
        reject(new RequestTimeoutError('WebSocket connect', connectTimeoutMs));
      }, connectTimeoutMs);

      const failPreOpen = (err: Error): void => {
        if (this.openDone) return;
        this.openDone = true;
        this.closedFlag = true;
        clearTimeout(timer);
        try { this.ws.close(1000, 'connect failed'); } catch { /* ignore */ }
        reject(err);
      };

      this.ws.onopen = () => {
        if (this.openDone) return;
        this.openDone = true;
        clearTimeout(timer);
        resolve();
      };

      this.ws.onmessage = (ev: { data: unknown }) => {
        if (this.closedFlag) return;
        const data = ev.data;
        if (typeof data === 'string') {
          // BWP over WebSocket is binary (§13) — refuse text rather than feeding strings.
          this.closedFlag = true;
          try { this.ws.close(1003, 'binary only'); } catch { /* ignore */ }
          this.handlers.onError(
            new ProtocolViolationError('BWP over WebSocket expects binary messages, got text'),
            true,
          );
          return;
        }
        if (data instanceof ArrayBuffer) {
          this.handlers.onData(new Uint8Array(data));
          return;
        }
        if (ArrayBuffer.isView(data)) {
          this.handlers.onData(new Uint8Array(data.buffer, data.byteOffset, data.byteLength));
          return;
        }
        // Fallback if an implementation ignored binaryType='arraybuffer' (Blob): serialize on a
        // promise chain so message ordering is strictly preserved.
        if (data && typeof (data as Blob).arrayBuffer === 'function') {
          const blobP = (data as Blob).arrayBuffer();
          this.blobChain = this.blobChain.then(async () => {
            if (this.closedFlag) return;
            try {
              const buf = await blobP;
              if (!this.closedFlag) this.handlers.onData(new Uint8Array(buf));
            } catch (e) {
              if (!this.closedFlag) {
                this.handlers.onError(e instanceof Error ? e : new BellowsError(String(e)));
              }
            }
          });
          return;
        }
        this.handlers.onError(new ProtocolViolationError('unsupported WebSocket message payload type'), true);
      };

      this.ws.onerror = (ev?: unknown) => {
        const msg =
          ev instanceof Error
            ? ev.message
            : ev && typeof (ev as { message?: unknown }).message === 'string'
              ? (ev as { message: string }).message
              : 'websocket transport error';
        if (!this.openDone) {
          failPreOpen(new BellowsError(msg));
          return;
        }
        if (!this.closedFlag) this.handlers.onError(new BellowsError(msg));
      };

      this.ws.onclose = (ev?: { code?: number; reason?: string }) => {
        const code = ev?.code ?? 1000;
        const reason = ev?.reason ? `: ${ev.reason}` : '';
        if (!this.openDone) {
          failPreOpen(new ConnectionClosedError(`websocket closed during connect (${code}${reason})`));
          return;
        }
        if (!this.closedFlag) {
          this.closedFlag = true;
          this.handlers.onClose({ message: `websocket closed (${code}${reason})` });
        }
      };
    });
  }

  // Same-tick write coalescing: BWP is a byte stream over WS (§13), so SUB+PUB (and replayed
  // REG/SUB batches) ride in ONE Binary WS message. Avoids Nagle + 40ms delayed-ACK stalls on
  // runtimes without TCP_NODELAY (e.g. Node's built-in undici WebSocket) and cuts syscalls.
  private pendingWrites: Uint8Array[] = [];
  private pendingBytes = 0;
  private flushScheduled = false;

  write(bytes: Uint8Array): void {
    if (this.closedFlag || this.ws.readyState !== WS_OPEN) {
      throw new ConnectionClosedError();
    }
    const copy = new Uint8Array(bytes.length);
    copy.set(bytes);
    this.pendingWrites.push(copy);
    this.pendingBytes += copy.length;

    // Bound staging memory on large same-tick bursts.
    if (this.pendingBytes >= 64 * 1024) {
      this.flushNow();
      return;
    }
    if (!this.flushScheduled) {
      this.flushScheduled = true;
      queueMicrotask(() => {
        try {
          this.flushNow();
        } catch (e) {
          this.abort();
          this.handlers.onError(e instanceof Error ? e : new ConnectionClosedError(String(e)));
        }
      });
    }
  }

  private flushNow(): void {
    this.flushScheduled = false;
    if (this.pendingWrites.length === 0) return;
    const batch = this.pendingWrites;
    const total = this.pendingBytes;
    this.pendingWrites = [];
    this.pendingBytes = 0;
    if (this.ws.readyState !== WS_OPEN) return;

    let out: Uint8Array;
    if (batch.length === 1) {
      out = batch[0]!;
    } else {
      out = new Uint8Array(total);
      let off = 0;
      for (const part of batch) {
        out.set(part, off);
        off += part.length;
      }
    }
    try {
      // Send the Uint8Array view itself (never bare .buffer — slab backing stores can be larger).
      this.ws.send(out);
    } catch (e) {
      this.abort();
      throw e instanceof Error ? e : new ConnectionClosedError(String(e));
    }
  }

  close(): void {
    if (this.closedFlag) return;
    // Flush any queued frames (including BWP CLOSE just written) synchronously BEFORE WS Close.
    try { this.flushNow(); } catch { /* best effort — still close WS */ }
    this.closedFlag = true;
    try {
      // Browser WebSocket sends queued binary messages before WS Close frame, so a BWP
      // CLOSE written right before close() is on the wire ahead of close.
      if (this.ws.readyState !== WS_CLOSED) this.ws.close(1000, 'close');
    } catch { /* already closing */ }
  }

  abort(): void {
    if (this.abortFlag) return;
    this.abortFlag = true;
    this.closedFlag = true;
    this.pendingWrites = [];
    this.pendingBytes = 0;
    this.flushScheduled = false;
    try {
      this.ws.close(1000);
    } catch { /* ignore */ }
  }
}
