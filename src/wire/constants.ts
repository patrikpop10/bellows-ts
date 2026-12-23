/**
 * BWP — Bellows Wire Protocol v0.1 constants.
 * Source of truth: bellows/docs/PROTOCOL.md (§2 framing, §3 frame catalog,
 * §8 close reasons). Any change there is a change here.
 */

/** Wire `protocolVersion` byte (PROTOCOL.md §10). */
export const PROTOCOL_VERSION = 1;

/** Frame kind bytes (§3). Values are u16 on the wire, little-endian. */
export const FrameKinds = {
  HELLO: 0x01,
  START: 0x02,
  WELCOME: 0x03,
  PING: 0x04,
  PONG: 0x05,
  CLOSE: 0x06,
  REG: 0x10,
  SUB: 0x11,
  UNSUB: 0x12,
  PUB: 0x13,
  DELIVER: 0x14,
  MPUB: 0x15,
  RSUB: 0x16, // route→route only; a client never sends these
  RUNSUB: 0x17,
} as const;
export type FrameKind = (typeof FrameKinds)[keyof typeof FrameKinds];

/** Only bit 7 is defined in v0 (§2). Writers must not set any other bit. */
export const FLAG_OPTIONAL = 0x80;

/** Ref modes (§1/§5): none / alias / inline. */
export const RefMode = {
  None: 0,
  Alias: 1,
  Inline: 2,
} as const;
export type RefMode = (typeof RefMode)[keyof typeof RefMode];

/** Caps bits (§3). */
export const Caps = {
  MPUB: 0x1, // reserved, body undefined in v0
  ROUTE: 0x2, // server-only; a client session is never granted it
} as const;

/** Close reasons (§8). */
export const CloseReason = {
  NORMAL: 0,
  SHUTDOWN: 1,
  AUTH_FAILED: 2,
  AUTH_TIMEOUT: 3,
  PROTOCOL_VIOLATION: 4,
  BAD_FRAME: 5,
  UNKNOWN_KIND: 6,
  PAYLOAD_TOO_BIG: 7,
  SLOW_CONSUMER: 8,
  MAX_SUBSCRIPTIONS: 9,
  HEARTBEAT_MISSED: 10,
  MAX_ALIASES: 11,
  BAD_ALIAS: 12,
  DUPLICATE_SID: 13,
  VERSION_MISMATCH: 14,
} as const;
export type CloseReason = (typeof CloseReason)[keyof typeof CloseReason];

export function closeReasonName(reason: number): string {
  const found = Object.entries(CloseReason).find(([, v]) => v === reason);
  return found ? found[0] : `UNKNOWN(${reason})`;
}

/**
 * Reader bounds (§9): readers cap `frameLen` at maxPayload + 128 (header+refs
 * slack) and control-frame bodies at 4 KiB. Trust nothing from the socket.
 */
export const CONTROL_BODY_MAX = 4096;

/** Strings are u16-prefixed; longer cannot be encoded (§9). */
export const MAX_STRING_BYTES = 0xffff;

/** Frame envelope size: u32 frameLen + u16 kind + u8 flags + u8 reserved. */
export const FRAME_HEADER_BYTES = 8;
