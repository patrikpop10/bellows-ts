/**
 * BWP frame envelope (PROTOCOL.md §2):
 *   u32 frameLen │ u16 kind │ u8 flags │ u8 reserved │ body[frameLen - 4]
 * The whole frame is 4 + frameLen bytes; frameLen counts everything after
 * itself. Readers buffer until the full frame is present — a frame never
 * leaves the reader unable to recover.
 */
import { FLAG_OPTIONAL, FRAME_HEADER_BYTES } from './constants.js';
import { ProtocolViolationError } from '../errors.js';
import { ByteReader } from './io.js';

export interface FrameEnvelope {
  kind: number;
  flags: number;
  /** The body bytes, copied out of the stream buffer. */
  body: Buffer;
}

/**
 * Writes one frame: bounds-checks before emitting (§2 — writers must reject
 * frames exceeding negotiated limits *before* buffering; the body-length cap
 * is the caller's job, this only enforces the u32/u16 envelope math).
 */
export function encodeFrame(kind: number, body: Buffer, flags = 0): Buffer {
  if ((flags & ~FLAG_OPTIONAL) !== 0) {
    throw new ProtocolViolationError(
      `flags 0x${flags.toString(16)} set undefined bits (only OPTIONAL 0x80 exists in v0)`,
    );
  }
  if (body.length + 4 > 0xffffffff) {
    throw new ProtocolViolationError('frame exceeds u32 frameLen');
  }
  const frame = Buffer.allocUnsafe(FRAME_HEADER_BYTES + body.length);
  frame.writeUInt32LE(body.length + 4, 0);
  frame.writeUInt16LE(kind, 4);
  frame.writeUInt8(flags, 6);
  frame.writeUInt8(0, 7); // reserved MUST be zero on the wire
  body.copy(frame, FRAME_HEADER_BYTES);
  return frame;
}

/** Decodes the envelope header only; body is a copy of the declared span. */
export function decodeEnvelope(buf: Buffer): FrameEnvelope {
  if (buf.length < FRAME_HEADER_BYTES) {
    throw new ProtocolViolationError(
      `envelope shorter than ${FRAME_HEADER_BYTES} bytes`,
    );
  }
  const frameLen = buf.readUInt32LE(0);
  if (frameLen < 4) {
    throw new ProtocolViolationError(`frameLen ${frameLen} < 4`);
  }
  const kind = buf.readUInt16LE(4);
  const flags = buf.readUInt8(6);
  const reserved = buf.readUInt8(7);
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
    body: Buffer.from(buf.subarray(FRAME_HEADER_BYTES, total)),
  };
}

/**
 * Stream reassembler: feed(socket chunks), pull complete frames. Scaffold
 * keeps a plain growing buffer (concat per chunk); the broker's ByteRing
 * discipline is the upgrade path — noted, not reimplemented here.
 */
export class FrameReader {
  private buf: Buffer = Buffer.alloc(0);

  constructor(private readonly maxFrameLen: number) {}

  feed(chunk: Buffer): void {
    this.buf =
      this.buf.length === 0
        ? Buffer.from(chunk)
        : Buffer.concat([this.buf, chunk]);
  }

  /** One complete frame, or null while the stream is short. */
  next(): FrameEnvelope | null {
    if (this.buf.length < FRAME_HEADER_BYTES) return null;
    const frameLen = this.buf.readUInt32LE(0);
    if (frameLen < 4) {
      throw new ProtocolViolationError(`frameLen ${frameLen} < 4`);
    }
    const declared = 4 + frameLen;
    // §9: bound BEFORE buffering/allocating — trust nothing from the socket.
    if (declared > this.maxFrameLen) {
      throw new ProtocolViolationError(
        `frame of ${declared} bytes exceeds the negotiated limit of ${this.maxFrameLen}`,
      );
    }
    if (this.buf.length < declared) return null;
    const env = decodeEnvelope(this.buf);
    this.buf = Buffer.from(this.buf.subarray(declared));
    return env;
  }

  /** Decode the body of a complete envelope; bounds-checked per field. */
  static body(env: FrameEnvelope): ByteReader {
    return new ByteReader(env.body);
  }
}
