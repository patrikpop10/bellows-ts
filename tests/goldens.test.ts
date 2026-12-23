/**
 * Golden vectors — byte-exact frames from bellows/docs/PROTOCOL.md §12.
 * One corpus, three consumers (the spec's own rule): the broker's C# suites
 * assert these same bytes; here the TypeScript codec must reproduce them
 * exactly or it is not speaking BWP.
 */
import { describe, expect, it } from 'vitest';
import {
  decodeHello,
  decodeWelcome,
  decodeReg,
  encodeStart,
  encodeReg,
  encodeSub,
  encodeUnsub,
  encodePub,
  encodePingBody,
} from '../src/wire/frames.js';
import { encodeFrame, decodeEnvelope, FrameReader } from '../src/wire/frame.js';
import { FrameKinds, RefMode } from '../src/wire/constants.js';

const hex = (b: Buffer | Uint8Array): string =>
  Buffer.from(b).toString('hex');

// §12 reference encoder vectors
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
};

const goldenBuf = (name: string): Buffer =>
  Buffer.from(GOLDENS[name]!, 'hex');

describe('golden vectors — encode matches the reference bytes', () => {
  it('START', () => {
    const f = encodeFrame(
      FrameKinds.START,
      encodeStart('golden-client', 's3cr3t'),
    );
    expect(hex(f)).toBe(GOLDENS.start);
  });

  it('PING / PONG (u64 opaque echoed unchanged)', () => {
    expect(
      hex(encodeFrame(FrameKinds.PING, encodePingBody(0x0123456789abcdefn))),
    ).toBe(GOLDENS.ping);
  });

  it('REG', () => {
    expect(hex(encodeFrame(FrameKinds.REG, encodeReg(0x65, 'orders.created')))).toBe(
      GOLDENS.reg,
    );
  });

  it('SUB (alias subject + alias queue)', () => {
    const body = encodeSub(1, { mode: RefMode.Alias, alias: 0x65 }, { mode: RefMode.Alias, alias: 0x66 });
    expect(hex(encodeFrame(FrameKinds.SUB, body))).toBe(GOLDENS.sub);
  });

  it('SUB inline', () => {
    const body = encodeSub(2, { mode: RefMode.Inline, subject: 'a.b' });
    expect(hex(encodeFrame(FrameKinds.SUB, body))).toBe(GOLDENS.sub_inline);
  });

  it('UNSUB', () => {
    expect(hex(encodeFrame(FrameKinds.UNSUB, encodeUnsub(2, 3)))).toBe(GOLDENS.unsub);
  });

  it('PUB (alias subject, inline reply, payload)', () => {
    const body = encodePub(
      { mode: RefMode.Alias, alias: 0x65 },
      Buffer.from('hello golden wire'),
      { mode: RefMode.Inline, subject: 'reply.inbox.x' },
    );
    expect(hex(encodeFrame(FrameKinds.PUB, body))).toBe(GOLDENS.pub);
  });

  it('PUB empty payload', () => {
    const body = encodePub({ mode: RefMode.Alias, alias: 0x65 }, new Uint8Array(0));
    expect(hex(encodeFrame(FrameKinds.PUB, body))).toBe(GOLDENS.pub_empty);
  });
});

describe('golden vectors — decode matches the reference fields', () => {
  it('HELLO', () => {
    const h = decodeHello(decodeEnvelope(goldenBuf('hello')).body);
    expect(h).toEqual({
      protocolVersion: 1,
      pingMax: 3,
      caps: 0,
      maxPayload: 0x00100000,
      pingIntervalMs: 5000,
      authTimeoutMs: 1000,
      serverId: 'bellows-golden-01',
    });
  });

  it('WELCOME', () => {
    const w = decodeWelcome(decodeEnvelope(goldenBuf('welcome')).body);
    expect(w.grantedCaps).toBe(0);
    expect(w.aliasMax).toBe(65536);
    expect(w.connId).toBe(0xdeadbeefcafebaben);
    expect(w.serverId).toBe('bellows-golden-01');
  });

  it('REG', () => {
    const r = decodeReg(decodeEnvelope(goldenBuf('reg')).body);
    expect(r).toEqual({ alias: 0x65, subject: 'orders.created' });
  });

  it('DELIVER (inline reply echo, payload last)', async () => {
    const { decodeDeliver } = await import('../src/wire/frames.js');
    const d = decodeDeliver(decodeEnvelope(goldenBuf('deliver')).body);
    expect(d.sid).toBe(1);
    expect(d.subject).toEqual({ alias: 0x65, mode: RefMode.Alias });
    expect(d.reply).toEqual({ alias: 0, mode: RefMode.Inline, inline: 'reply.inbox.x' });
    expect(d.payload.toString()).toBe('world');
  });

  it('optional unknown kind is skippable (§2)', () => {
    const env = decodeEnvelope(goldenBuf('optional_unknown'));
    expect(env.kind).toBe(0xffff);
    expect(env.flags & 0x80).toBe(0x80);
  });
});

describe('framing safety (§9 — trust nothing from the socket)', () => {
  it('frameLen < 4 is a violation', () => {
    expect(() => decodeEnvelope(Buffer.from('02000000', 'hex'))).toThrow();
  });

  it('truncation waits rather than crashes', () => {
    const reader = new FrameReader(1024);
    const full = goldenBuf('reg');
    reader.feed(full.subarray(0, 5));
    expect(reader.next()).toBeNull();
    reader.feed(full.subarray(5));
    const env = reader.next();
    expect(env?.kind).toBe(FrameKinds.REG);
  });

  it('two frames in one chunk split correctly', () => {
    const reader = new FrameReader(1024);
    reader.feed(Buffer.concat([goldenBuf('ping'), goldenBuf('pong')]));
    expect(reader.next()?.kind).toBe(FrameKinds.PING);
    expect(reader.next()?.kind).toBe(FrameKinds.PONG);
    expect(reader.next()).toBeNull();
  });

  it('oversized frame is rejected at the reader cap', () => {
    const reader = new FrameReader(8);
    // a valid-looking frame (frameLen 104) that exceeds the 8-byte cap
    const big = Buffer.allocUnsafe(4 + 104);
    big.writeUInt32LE(104, 0);
    reader.feed(big);
    expect(() => reader.next()).toThrow(/exceeds the negotiated limit/);
  });

  it('oversized string is rejected before writing (§9)', () => {
    expect(() =>
      encodeReg(1, 'x'.repeat(65_536)),
    ).toThrow();
  });

  it('alias-0 refs are rejected before writing (§5)', () => {
    // @ts-expect-error — deliberately probing the runtime check
    expect(() => encodeReg(0, 'orders.created')).toThrow(/alias 0/);
  });
});
