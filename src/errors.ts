/** Typed error surface — every close path resolves to one of these. */

export class BellowsError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'BellowsError';
  }
}

/** The link is down (or was never up). Publishes-while-down throw by design —
 * at-most-once stays explicit, never silently dropped-then-queued. */
export class ConnectionClosedError extends BellowsError {
  constructor(message = 'connection is closed') {
    super(message);
    this.name = 'ConnectionClosedError';
  }
}

/** Framing/semantics violation — the peer sent something illegal (§8 reason 4). */
export class ProtocolViolationError extends BellowsError {
  constructor(message: string) {
    super(message);
    this.name = 'ProtocolViolationError';
  }
}

/** Server sent CLOSE — reason + operator-facing message from the wire (§8). */
export class ServerClosedError extends BellowsError {
  constructor(
    public readonly reason: number,
    message: string,
  ) {
    super(`server closed (${reason}): ${message}`);
    this.name = 'ServerClosedError';
  }
}

/** Request/reply timeout. */
export class RequestTimeoutError extends BellowsError {
  constructor(subject: string, timeoutMs: number) {
    super(`request to '${subject}' timed out after ${timeoutMs} ms`);
    this.name = 'RequestTimeoutError';
  }
}
