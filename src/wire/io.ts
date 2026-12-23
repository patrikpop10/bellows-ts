/**
 * Bounds-checked byte reader / growable writer for BWP frame bodies.
 *
 * Rule carried over from the broker's M0 discipline: never allocate from a
 * wire length before bounding it — every `readX` checks the remaining bytes
 * first and throws ProtocolViolationError on truncation.
 *
 * Browser-safe: Uint8Array + DataView + TextEncoder/TextDecoder only (no Buffer
 * or node:* imports). On Node/Bun returned byte slices are real Buffers (see
 * src/bytes.ts) so `.toString('utf8')` behaviour is unchanged.
 */
import { MAX_STRING_BYTES } from './constants.js';
import { ProtocolViolationError } from '../errors.js';
import { allocBytes, copyBytes } from '../bytes.js';

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder('utf-8');

export class ByteReader {
  private readonly buf: Uint8Array;
  private readonly view: DataView;
  private pos: number;

  constructor(buf: Uint8Array, offset = 0) {
    this.buf = buf;
    this.view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
    this.pos = offset;
  }

  get remaining(): number {
    return this.buf.length - this.pos;
  }

  private need(n: number): void {
    if (this.remaining < n) {
      throw new ProtocolViolationError(
        `truncated frame body: need ${n} bytes, have ${this.remaining}`,
      );
    }
  }

  u8(): number {
    this.need(1);
    return this.buf[this.pos++]!;
  }

  u16(): number {
    this.need(2);
    const v = this.view.getUint16(this.pos, true);
    this.pos += 2;
    return v;
  }

  u32(): number {
    this.need(4);
    const v = this.view.getUint32(this.pos, true);
    this.pos += 4;
    return v;
  }

  u64(): bigint {
    this.need(8);
    const v = this.view.getBigUint64(this.pos, true);
    this.pos += 8;
    return v;
  }

  /** Copies — the reader never hands out a view into the frame buffer. */
  bytes(n: number): Uint8Array {
    this.need(n);
    const v = copyBytes(this.buf.subarray(this.pos, this.pos + n));
    this.pos += n;
    return v;
  }

  /** u16 byteLength + UTF-8 (binary-safe; no NUL rules — §1). */
  string(): string {
    const len = this.u16();
    this.need(len);
    const s = utf8Decoder.decode(this.buf.subarray(this.pos, this.pos + len));
    this.pos += len;
    return s;
  }
}

export class ByteWriter {
  private buf: Uint8Array;
  private view: DataView;
  private pos = 0;

  constructor(initial = 64) {
    this.buf = allocBytes(initial);
    this.view = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
  }

  private ensure(n: number): void {
    if (this.pos + n <= this.buf.length) return;
    let cap = this.buf.length * 2 || 64;
    while (cap < this.pos + n) cap *= 2;
    const next = allocBytes(cap);
    next.set(this.buf.subarray(0, this.pos), 0);
    this.buf = next;
    this.view = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
  }

  u8(v: number): this {
    this.ensure(1);
    this.buf[this.pos++] = v & 0xff;
    return this;
  }

  u16(v: number): this {
    this.ensure(2);
    this.view.setUint16(this.pos, v, true);
    this.pos += 2;
    return this;
  }

  u32(v: number): this {
    this.ensure(4);
    this.view.setUint32(this.pos, v >>> 0, true);
    this.pos += 4;
    return this;
  }

  u64(v: bigint): this {
    this.ensure(8);
    this.view.setBigUint64(this.pos, BigInt.asUintN(64, v), true);
    this.pos += 8;
    return this;
  }

  raw(b: Uint8Array): this {
    this.ensure(b.length);
    this.buf.set(b, this.pos);
    this.pos += b.length;
    return this;
  }

  /** Encodes `u16 byteLength + UTF-8`; rejects > 65 535 bytes before writing (§9). */
  string(s: string): this {
    const encoded = utf8Encoder.encode(s);
    if (encoded.length > MAX_STRING_BYTES) {
      throw new ProtocolViolationError(
        `string of ${encoded.length} bytes exceeds the 65 535-byte wire limit`,
      );
    }
    this.u16(encoded.length);
    this.ensure(encoded.length);
    this.buf.set(encoded, this.pos);
    this.pos += encoded.length;
    return this;
  }

  finish(): Uint8Array {
    return copyBytes(this.buf.subarray(0, this.pos));
  }
}
