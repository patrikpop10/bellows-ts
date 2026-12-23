/**
 * Per-frame codecs (PROTOCOL.md §3). Encode mirrors the C# `Frames` writer
 * (field order, never memory layout; padding fields explicit); decode is
 * bounds-checked in ByteReader. Field groups are encoded in declaration order.
 */
import { FrameKinds, RefMode } from './constants.js';
import { ProtocolViolationError } from '../errors.js';
import { ByteReader, ByteWriter } from './io.js';

// ---------------------------------------------------------------------------
// Ref encoding invariants (§3/§5): alias mode ⇒ alias field carries the value
// and must be non-zero; inline/none modes ⇒ alias field MUST be 0. The
// fixed-width layouts below carry both alias fields, then both mode bytes,
// then inline strings — in §3 declaration order, never interleaved.
// ---------------------------------------------------------------------------

export type Ref =
  | { mode: typeof RefMode.None }
  | { mode: typeof RefMode.Alias; alias: number }
  | { mode: typeof RefMode.Inline; subject: string };

// ---------------------------------------------------------------------------
// START (client→server): u8 protocolVersion, u8 rsv0, u16 rsv1, u32 caps +
// string clientId, token, user, password — all four always present (§3).
// ---------------------------------------------------------------------------

export function encodeStart(
  clientId: string,
  token = '',
  user = '',
  password = '',
  protocolVersion = 1,
): Uint8Array {
  const w = new ByteWriter(64);
  w.u8(protocolVersion).u8(0).u16(0).u32(0); // client requests no caps
  w.string(clientId).string(token).string(user).string(password);
  return w.finish();
}

// ---------------------------------------------------------------------------
// REG (both): u32 alias + string subject. Alias space is per-direction,
// per-connection; bindings are immutable for the connection lifetime (§5).
// ---------------------------------------------------------------------------

export function encodeReg(alias: number, subject: string): Uint8Array {
  if (alias === 0) {
    throw new ProtocolViolationError('REG with alias 0 (§5)');
  }
  const w = new ByteWriter(32);
  w.u32(alias).string(subject);
  return w.finish();
}

export function decodeReg(body: Uint8Array): { alias: number; subject: string } {
  const r = new ByteReader(body);
  const alias = r.u32();
  const subject = r.string();
  if (alias === 0) throw new ProtocolViolationError('REG with alias 0');
  return { alias, subject };
}

// ---------------------------------------------------------------------------
// SUB (client→server): u32 sid, u32 subjAlias, u32 queueAlias,
// u8 subjMode, u8 queueMode, u8 rsv0, u8 rsv1 + (string subject if subjMode=2)
// + (string queue if queueMode=2). Alias fields are GROUPED (both u32s first),
// then both mode bytes — never interleaved per-ref (§3 field order).
// ---------------------------------------------------------------------------

function refAlias(r: Ref): number {
  return r.mode === RefMode.Alias ? r.alias : 0;
}

function writeInline(w: ByteWriter, r: Ref): void {
  if (r.mode === RefMode.Inline) w.string(r.subject);
}

export function encodeSub(sid: number, subject: Ref, queue?: Ref): Uint8Array {
  const q: Ref = queue ?? { mode: RefMode.None };
  const w = new ByteWriter(48);
  w.u32(sid);
  w.u32(refAlias(subject));
  w.u32(refAlias(q));
  w.u8(subject.mode).u8(q.mode);
  w.u8(0).u8(0); // rsv0, rsv1
  writeInline(w, subject);
  writeInline(w, q);
  return w.finish();
}

// ---------------------------------------------------------------------------
// UNSUB (client→server): u32 sid, u32 maxMsgs. 0 = remove immediately (§6).
// ---------------------------------------------------------------------------

export function encodeUnsub(sid: number, maxMsgs = 0): Uint8Array {
  const w = new ByteWriter(8);
  w.u32(sid).u32(maxMsgs);
  return w.finish();
}

// ---------------------------------------------------------------------------
// PUB (client→server, hot path): u32 subjAlias, u32 replyAlias, u8 subjMode,
// u8 replyMode, u16 reserved + strings per mode + rest = payload (§3).
// 12-byte fixed prefix + payload — same shape the broker optimizes for.
// ---------------------------------------------------------------------------

export function encodePub(
  subject: Ref,
  payload: Uint8Array,
  reply?: Ref,
): Uint8Array {
  const r = reply ?? { mode: RefMode.None };
  const body = new ByteWriter(16 + payload.length);
  body.u32(refAlias(subject));
  body.u32(refAlias(r));
  body.u8(subject.mode).u8(r.mode);
  body.u16(0); // reserved
  writeInline(body, subject);
  writeInline(body, r);
  body.raw(payload);
  return body.finish();
}

export interface DeliverFrame {
  sid: number;
  subject: { alias: number; mode: number; inline?: string };
  reply: { alias: number; mode: number; inline?: string };
  payload: Uint8Array;
}

/** DELIVER (server→client): u32 sid, u32 subjAlias, u32 replyAlias,
 * u8 subjMode, u8 replyMode, u16 reserved + strings per mode + payload. */
export function decodeDeliver(body: Uint8Array): DeliverFrame {
  const r = new ByteReader(body);
  const sid = r.u32();
  const subjAlias = r.u32();
  const replyAlias = r.u32();
  const subjMode = r.u8();
  const replyMode = r.u8();
  r.u16(); // reserved
  const subjInline = subjMode === RefMode.Inline ? r.string() : undefined;
  const replyInline = replyMode === RefMode.Inline ? r.string() : undefined;
  const payload = r.bytes(r.remaining);
  return {
    sid,
    subject: { alias: subjAlias, mode: subjMode, inline: subjInline },
    reply: { alias: replyAlias, mode: replyMode, inline: replyInline },
    payload,
  };
}

// ---------------------------------------------------------------------------
// HELLO (server→client, first bytes ever sent — §4): u8 protocolVersion,
// u8 pingMax, u32 caps, u32 maxPayload, u32 pingIntervalMs, u16 authTimeoutMs
// + string serverId.
// ---------------------------------------------------------------------------

export function decodeHello(body: Uint8Array): {
  protocolVersion: number;
  pingMax: number;
  caps: number;
  maxPayload: number;
  pingIntervalMs: number;
  authTimeoutMs: number;
  serverId: string;
} {
  const r = new ByteReader(body);
  const protocolVersion = r.u8();
  const pingMax = r.u8();
  const caps = r.u32();
  const maxPayload = r.u32();
  const pingIntervalMs = r.u32();
  const authTimeoutMs = r.u16();
  const serverId = r.string();
  return {
    protocolVersion,
    pingMax,
    caps,
    maxPayload,
    pingIntervalMs,
    authTimeoutMs,
    serverId,
  };
}

// ---------------------------------------------------------------------------
// WELCOME (server→client): u32 grantedCaps, u32 aliasMax, u64 connId,
// u64 serverTimeMs + string serverId (§3).
// ---------------------------------------------------------------------------

export function decodeWelcome(body: Uint8Array): {
  grantedCaps: number;
  aliasMax: number;
  connId: bigint;
  serverTimeMs: bigint;
  serverId: string;
} {
  const r = new ByteReader(body);
  const grantedCaps = r.u32();
  const aliasMax = r.u32();
  const connId = r.u64();
  const serverTimeMs = r.u64();
  const serverId = r.string();
  return { grantedCaps, aliasMax, connId, serverTimeMs, serverId };
}

// ---------------------------------------------------------------------------
// PING / PONG (both): u64 opaque, echoed unchanged (§7).
// ---------------------------------------------------------------------------

export function encodePingBody(opaque: bigint): Uint8Array {
  return new ByteWriter(8).u64(opaque).finish();
}

export { FrameKinds };
