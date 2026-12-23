/**
 * Bounds-checked byte reader / growable writer for BWP frame bodies.
 *
 * Rule carried over from the broker's M0 discipline: never allocate from a
 * wire length before bounding it — every `readX` checks the remaining bytes
 * first and throws ProtocolViolationError on truncation.
 */
import {
  MAX_STRING_BYTES,
} from './constants.js';
import { ProtocolViolationError } from '../errors.js';

export class ByteReader {
  private readonly buf: Buffer;
  private pos: number;

  constructor(buf: Buffer, offset = 0) {
    this.buf = buf;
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
    return this.buf.readUInt8(this.pos++);
  }

  u16(): number {
    this.need(2);
    const v = this.buf.readUInt16LE(this.pos);
    this.pos += 2;
    return v;
  }

  u32(): number {
    this.need(4);
    const v = this.buf.readUInt32LE(this.pos);
    this.pos += 4;
    return v;
  }

  u64(): bigint {
    this.need(8);
    const v = this.buf.readBigUInt64LE(this.pos);
    this.pos += 8;
    return v;
  }

  /** Copies — the reader never hands out a view into the frame buffer. */
  bytes(n: number): Buffer {
    this.need(n);
    const v = Buffer.from(this.buf.subarray(this.pos, this.pos + n));
    this.pos += n;
    return v;
  }

  /** u16 byteLength + UTF-8 (binary-safe; no NUL rules — §1). */
  string(): string {
    const len = this.u16();
    return this.bytes(len).toString('utf8');
  }
}

export class ByteWriter {
  private buf: Buffer;
  private pos = 0;

  constructor(initial = 64) {
    this.buf = Buffer.allocUnsafe(initial);
  }

  private ensure(n: number): void {
    if (this.pos + n <= this.buf.length) return;
    let cap = this.buf.length * 2;
    while (cap < this.pos + n) cap *= 2;
    const next = Buffer.allocUnsafe(cap);
    this.buf.copy(next, 0, 0, this.pos);
    this.buf = next;
  }

  u8(v: number): this {
    this.ensure(1);
    this.buf.writeUInt8(v, this.pos++);
    return this;
  }

  u16(v: number): this {
    this.ensure(2);
    this.buf.writeUInt16LE(v, this.pos);
    this.pos += 2;
    return this;
  }

  u32(v: number): this {
    this.ensure(4);
    this.buf.writeUInt32LE(v, this.pos);
    this.pos += 4;
    return this;
  }

  u64(v: bigint): this {
    this.ensure(8);
    this.buf.writeBigUInt64LE(v, this.pos);
    this.pos += 8;
    return this;
  }

  raw(b: Uint8Array): this {
    this.ensure(b.length);
    Buffer.from(b.buffer, b.byteOffset, b.byteLength).copy(
      this.buf,
      this.pos,
      0,
      b.byteLength,
    );
    this.pos += b.byteLength;
    return this;
  }

  /** Encodes `u16 byteLength + UTF-8`; rejects > 65 535 bytes before writing (§9). */
  string(s: string): this {
    const len = Buffer.byteLength(s, 'utf8');
    if (len > MAX_STRING_BYTES) {
      throw new ProtocolViolationError(
        `string of ${len} bytes exceeds the 65 535-byte wire limit`,
      );
    }
    this.u16(len);
    this.ensure(len);
    this.buf.write(s, this.pos, len, 'utf8');
    this.pos += len;
    return this;
  }

  finish(): Buffer {
    return Buffer.from(this.buf.subarray(0, this.pos));
  }
}
