/**
 * Node TCP transport (`node:net`) — isolated here so browser entry graphs never touch it.
 * Node/Bun entry points import this module for its registration side effect.
 *
 * Persistent `'error'` listener discipline (uncommitted fix preserved):
 * a socket can emit another `'error'` (e.g. EPIPE from an in-flight write) after the
 * first error or close — removing the listener would let Node throw an uncaught
 * exception and crash the host process. Never removed, including after close().
 */
import { createConnection, type Socket } from 'node:net';
import { ConnectionClosedError } from '../errors.js';
import {
  registerTcpFactory,
  type Transport,
  type TransportFactory,
  type TransportHandlers,
} from '../transport.js';

export class NodeTcpTransport implements Transport {
  public readonly socket: Socket;
  private openDone = false;
  private closedFlag = false;

  constructor(
    host: string,
    port: number,
    private readonly handlers: TransportHandlers,
  ) {
    const socket = createConnection({ host, port });
    socket.setNoDelay(true); // explicit TCP_NODELAY — never wait on Nagle for small BWP frames
    this.socket = socket;

    // Persistent (not `once`) — NEVER removed, even after close.
    socket.on('error', (err: Error) => {
      if (!this.closedFlag) this.handlers.onError(err);
    });

    socket.on('data', (chunk: Buffer) => {
      if (!this.closedFlag) this.handlers.onData(chunk);
    });

    socket.once('close', () => {
      this.closedFlag = true;
      if (this.openDone) this.handlers.onClose({ message: 'transport closed' });
      else this.openReject?.(new ConnectionClosedError('transport closed during connect'));
    });
  }

  private openReject?: (e: Error) => void;

  open(connectTimeoutMs: number): Promise<void> {
    if (this.closedFlag) return Promise.reject(new ConnectionClosedError('transport closed during connect'));
    return new Promise<void>((resolve, reject) => {
      this.openReject = reject;
      const timer = setTimeout(() => {
        if (this.openDone || this.closedFlag) return;
        this.closedFlag = true;
        try { this.socket.destroy(); } catch { /* ignore */ }
        reject(new ConnectionClosedError(`TCP connect timed out after ${connectTimeoutMs} ms`));
      }, connectTimeoutMs);

      const onConnect = (): void => {
        if (this.openDone || this.closedFlag) return;
        this.openDone = true;
        clearTimeout(timer);
        this.openReject = undefined;
        resolve();
      };
      const onEarlyError = (err: Error): void => {
        if (this.openDone || this.closedFlag) return;
        this.openDone = true;
        clearTimeout(timer);
        this.closedFlag = true;
        this.openReject = undefined;
        reject(err);
      };
      this.socket.once('connect', onConnect);
      this.socket.on('error', onEarlyError); // settled via openDone flag; never removed
    });
  }

  write(bytes: Uint8Array): void {
    if (this.closedFlag) throw new ConnectionClosedError();
    // Single synchronous socket.write per call — preserves exact frame order on TCP.
    this.socket.write(bytes);
  }

  close(): void {
    if (this.closedFlag) return;
    this.closedFlag = true;
    try {
      // end(), not destroy(): destroy can discard queued bytes (e.g. CLOSE frame we just
      // wrote) — FIN follows queued bytes. Persistent 'error' listener stays attached.
      this.socket.end();
    } catch { /* already torn down */ }
  }

  abort(): void {
    this.closedFlag = true;
    try {
      this.socket.destroy();
    } catch { /* ignore */ }
  }
}

registerTcpFactory((host: string, port: number) => (handlers) => new NodeTcpTransport(host, port, handlers));
