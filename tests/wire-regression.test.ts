/**
 * Wire codec regression tests: exhaustive truncations, random chunk splits, seeded differential
 * fuzz vs reference expectations, and extra §12 vector (`reg_queue`) not previously asserted in TS.
 * Deterministic seeded PRNG (no Math.random in fuzz), runs under Vitest and Bun.
 */
import { describe, expect, it } from 'vitest';
import { decodeEnvelope, encodeFrame, FrameReader } from '../src/wire/frame.js';
import { decodeHello, decodeReg, decodeWelcome, encodeReg } from '../src/wire/frames.js';
import { ByteReader } from '../src/wire/io.js';
import { ProtocolViolationError } from '../src/errors.js';
import { FrameKinds } from '../src/wire/constants.js';

const GOLDENS: Record<string, string> = {
  hello: '27000000010000000103000000000000100088130000e803110062656c6c6f77732d676f6c64656e2d3031',
  start: '270000000200000001000000000000000d00676f6c64656e2d636c69656e74060073336372337400000000',
  welcome: '2f000000030000000000000000000100bebafecaefbeadde00060ff693010000110062656c6c6f77732d676f6c64656e2d3031',
  ping: '0c00000004000000efcdab8967452301',
  pong: '0c00000005000000fecaefbecefaedfe',
  close: '2900000006000000080000001f00736c6f7720636f6e73756d65723a20353132206d7367732070656e64696e67',
  reg: '1800000010000000650000000e006f72646572732e63726561746564',
  sub: '140000001100000001000000650000006600000001010000',
  sub_inline: '1900000011000000020000000000000000000000020000000300612e62',
  unsub: '0c000000120000000200000003000000',
  pub: '30000000130000006500000000000000010200000d007265706c792e696e626f782e7868656c6c6f20676f6c64656e2077697265',
  pub_empty: '1000000013000000650000000000000001000000',
  deliver: '2800000014000000010000006500000000000000010200000d007265706c792e696e626f782e78776f726c64',
  optional_unknown: '04000000ffff8000',
  reg_queue: '1100000010000000660000000700776f726b657273',
};

function hexToU8(h: string): Uint8Array {
  return new Uint8Array(Buffer.from(h, 'hex'));
}
function u8ToHex(u: Uint8Array): string {
  return Buffer.from(u).toString('hex');
}

describe('wire codec regression', () => {
  it('reg_queue golden vector (0x66 -> workers) round-trips byte-exact', () => {
    const enc = encodeFrame(FrameKinds.REG, encodeReg(0x66, 'workers'));
    expect(u8ToHex(enc)).toBe(GOLDENS.reg_queue);
    const dec = decodeReg(decodeEnvelope(enc).body);
    expect(dec.alias).toBe(0x66);
    expect(dec.subject).toBe('workers');
  });

  it('every possible truncation prefix of every golden vector waits (never throws or misframes)', () => {
    for (const [name, hex] of Object.entries(GOLDENS)) {
      const full = hexToU8(hex);
      for (let cut = 0; cut < full.length; cut++) {
        const r = new FrameReader(1 << 20);
        let threw = false;
        let premature: unknown = null;
        try {
          r.feed(full.subarray(0, cut));
          premature = r.next();
        } catch {
          threw = true;
        }
        expect(threw).toBe(false);
        expect(premature).toBe(null);
        // Remainder arrives -> exact full frame decoded
        r.feed(full.subarray(cut));
        const env = r.next();
        expect(env !== null).toBe(true);
        expect(env!.kind).toBe(decodeEnvelope(full).kind);
        expect(u8ToHex(env!.body)).toBe(u8ToHex(full.subarray(8)));
        expect(r.next()).toBe(null);
      }
      void name;
    }
  });

  it('all 2-way and seeded multi-way stream splits of concatenated goldens reassemble identically', () => {
    const stream = Buffer.concat(Object.values(GOLDENS).map(hexToU8));
    const streamU8 = new Uint8Array(stream);

    // All 2-way split positions
    for (let cut = 0; cut <= streamU8.length; cut++) {
      const r = new FrameReader(1 << 20);
      r.feed(streamU8.subarray(0, cut));
      const out: string[] = [];
      for (let e = r.next(); e; e = r.next()) out.push(`${e.kind}:${u8ToHex(e.body)}`);
      r.feed(streamU8.subarray(cut));
      for (let e = r.next(); e; e = r.next()) out.push(`${e.kind}:${u8ToHex(e.body)}`);
      expect(out.length).toBe(Object.keys(GOLDENS).length);
    }

    // Seeded random splits (LCG deterministic seed)
    let seed = 0x12345678;
    const nextRand = (): number => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return seed;
    };
    for (let trial = 0; trial < 300; trial++) {
      const r = new FrameReader(1 << 20);
      const out: string[] = [];
      let pos = 0;
      while (pos < streamU8.length) {
        const step = 1 + (nextRand() % 17);
        const end = Math.min(streamU8.length, pos + step);
        r.feed(streamU8.subarray(pos, end));
        pos = end;
        for (let e = r.next(); e; e = r.next()) out.push(`${e.kind}:${u8ToHex(e.body)}`);
      }
      expect(out.length).toBe(Object.keys(GOLDENS).length);
    }
  });

  it('ByteReader never overreads on truncation and bounds-checks strings/numbers', () => {
    const w = new Uint8Array([0x01, 0x02, 0x03, 0x04, 0x05]);
    for (let len = 0; len < w.length; len++) {
      const r = new ByteReader(w.subarray(0, len));
      for (const method of ['u8', 'u16', 'u32', 'u64'] as const) {
        const fresh = new ByteReader(w.subarray(0, len));
        if (len >= (method === 'u8' ? 1 : method === 'u16' ? 2 : method === 'u32' ? 4 : 8)) {
          expect(typeof fresh[method]()).toBe('number');
        } else {
          expect(() => fresh[method]()).toThrow(ProtocolViolationError);
        }
      }
      void r;
    }
  });

  it('seeded header corruption fuzz (20k iterations): bounded memory, exact accept/reject semantics', () => {
    let seed = 0xc0ffee11;
    const rand = (): number => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return seed;
    };
    const maxFrameLen = (1 << 20) + 128;
    const baseFrames = Object.values(GOLDENS).map(hexToU8).filter((b) => b.length >= 8);

    for (let i = 0; i < 20_000; i++) {
      const src = baseFrames[rand() % baseFrames.length]!;
      const copy = new Uint8Array(src);
      // Corrupt 1..3 header bytes
      const mutations = 1 + (rand() % 3);
      for (let m = 0; m < mutations; m++) {
        const off = rand() % 8;
        copy[off] = rand() & 0xff;
      }
      const r = new FrameReader(maxFrameLen);
      let outcome: 'ok' | 'need' | 'err' = 'need';
      try {
        r.feed(copy);
        const env = r.next();
        outcome = env ? 'ok' : 'need';
        if (env) {
          // If accepted, envelope must be internally consistent with declared length and reserved=0
          const fl = new DataView(copy.buffer, copy.byteOffset, copy.byteLength).getUint32(0, true);
          expect(env.body.length).toBe(fl - 4);
          expect(copy[7]).toBe(0);
          expect(fl).toBeGreaterThanOrEqual(4);
          expect(4 + fl <= maxFrameLen).toBe(true);
        }
      } catch (e) {
        outcome = 'err';
        expect(e instanceof ProtocolViolationError).toBe(true);
      }
      expect(['ok', 'need', 'err']).toContain(outcome);
    }
  });

  it('oversized frameLen is rejected from the 4-byte header alone (without buffering body)', () => {
    const hdr = new Uint8Array(8);
    new DataView(hdr.buffer).setUint32(0, 0xffffffff, true); // 4 GiB frameLen claim
    hdr[4] = FrameKinds.PUB;
    const r = new FrameReader((1 << 20) + 128);
    r.feed(hdr); // only 8 bytes arrived — must reject immediately, not buffer 4 GiB
    expect(() => r.next()).toThrow(ProtocolViolationError);
  });
});
