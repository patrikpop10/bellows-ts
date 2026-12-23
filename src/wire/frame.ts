/**
 * BWP frame envelope (PROTOCOL.md §2):
 *   u32 frameLen │ u16 kind │ u8 flags │ u8 reserved │ body[frameLen - 4]
 * The whole frame is 4 + frameLen bytes; frameLen counts everything after
 * itself. Readers buffer until the full frame is present — a frame never
 * leaves the reader unable to recover.
 *
 * Works over arbitrary stream chunks (TCP packets or WebSocket messages —
 * a BWP frame may span WS messages or share one WS message with other frames).
 */
import { FLAG_OPTIONAL, FRAME_HEADER_BYTES } from './constants.js';
import { ProtocolViolationError } from '../errors.js';
import { allocBytes, copyBytes } from '../bytes.js';
import { ByteReader } from './io.js';

export interface FrameEnvelope {
  kind: number;
  flags: number;
  /** The body bytes, copied out of the stream buffer (Buffer on Node/Bun, Uint8Array in browsers). */
  body: Uint8Array;
}

/**
 * Writes one frame: bounds-checks before emitting (§2). Body length cap against
 * negotiated maxPayload is the caller's job, this enforces envelope/flags rules.
 */
export function encodeFrame(kind: number, body: Uint8Array, flags = 0): Uint8Array {
  if ((flags & ~FLAG_OPTIONAL) !== 0) {
    throw new ProtocolViolationError(
      `flags 0x${flags.toString(16)} set undefined bits (only OPTIONAL 0x80 exists in v0)`,
    );
  }
  if (body.length + 4 > 0xffffffff) {
    throw new ProtocolViolationError('frame exceeds u32 frameLen');
  }
  const frame = allocBytes(FRAME_HEADER_BYTES + body.length);
  const dv = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
  dv.setUint32(0, body.length + 4, true);
  dv.setUint16(4, kind, true);
  frame[6] = flags;
  frame[7] = 0; // reserved MUST be zero on the wire
  frame.set(body, FRAME_HEADER_BYTES);
  return frame;
}

/** Decodes the envelope header only; body is a copy of the declared span. */
export function decodeEnvelope(buf: Uint8Array): FrameEnvelope {
  if (buf.length < FRAME_HEADER_BYTES) {
    throw new ProtocolViolationError(
      `envelope shorter than ${FRAME_HEADER_BYTES} bytes`,
    );
  }
  const dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  const frameLen = dv.getUint32(0, true);
  if (frameLen < 4) {
    throw new ProtocolViolationError(`frameLen ${frameLen} < 4`);
  }
  const kind = dv.getUint16(4, true);
  const flags = buf[6]!;
  const reserved = buf[7]!;
  if (reserved !== 0) {
    throw new ProtocolViolationError('reserved byte nonzero');
  }
  const total = 4 + frameLen;
  if (buf.length < total) {
    throw new ProtocolViolationError(
      `declared frame length ${total} exceeds buffer of ${buf.length}`,
    );
  }
  return {
    kind,
    flags,
    body: copyBytes(buf.subarray(FRAME_HEADER_BYTES, total)),
  };
}

/**
 * Stream reassembler: feed(chunk: Uint8Array), pull complete frames via next().
 * Maintains an unconsumed cursor so draining many frames from one coalesced chunk
 * does not repeatedly copy the tail; only appends fresh chunks into free space.
 */
export class FrameReader {
  private buf: Uint8Array = allocBytes(0);
  private start = 0; // index of first unconsumed byte

  constructor(private readonly maxFrameLen: number) {}

  feed(chunk: Uint8Array): void {
    if (chunk.length === 0) return;
    const unconsumed = this.buf.length - this.start;
    if (this.start > 0 && (this.start >= 65_536 || this.start >= this.buf.length / 2)) {
      // Compact consumed prefix out of memory before appending.
      const next = allocBytes(unconsumed + chunk.length);
      next.set(this.buf.subarray(this.start), 0);
      next.set(chunk, unconsumed);
      this.buf = next;
      this.start = 0;
      return;
    }
    if (this.start === this.buf.length) {
      this.buf = allocBytes(chunk.length);
      this.buf.set(chunk, 0);
      this.start = 0;
      return;
    }
    const next = allocBytes(unconsumed + chunk.length);
    next.set(this.buf.subarray(this.start), 0);
    next.set(chunk, unconsumed);
    this.buf = next;
    this.start = 0;
  }

  /** One complete frame, or null while the stream is short. */
  next(): FrameEnvelope | null {
    const avail = this.buf.length - this.start;
    if (avail < FRAME_HEADER_BYTES) return null;
    const dv = new DataView(this.buf.buffer, this.buf.byteOffset + this.start, avail);
    const frameLen = dv.getUint32(0, true);
    if (frameLen < 4) {
      throw new ProtocolViolationError(`frameLen ${frameLen} < 4`);
    }
    const declared = 4 + frameLen;
    // §9: bound BEFORE waiting for/buffering payload body — reject oversize from the 4-byte length alone.
    if (declared > this.maxFrameLen) {
      throw new ProtocolViolationError(
        `frame of ${declared} bytes exceeds the negotiated limit of ${this.maxFrameLen}`,
      );
    }
    if (avail < declared) return null;
    const slice = this.buf.subarray(this.start, this.start + declared);
    const env = decodeEnvelope(slice);
    this.start += declared;
    if (this.start === this.buf.length) {
      this.buf = allocBytes(0);
      this.start = 0;
    }
    return env;
  }

  /** Decode the body of a complete envelope; bounds-checked per field. */
  static body(env: FrameEnvelope): ByteReader {
    return new ByteReader(env.body);
  }
}
