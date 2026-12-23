/**
 * Live integration: the client dials a real in-process TCP server that speaks
 * the §12 golden frames (HELLO/WELCOME/CLOSE verbatim from the spec). This is
 * the loopback-handshake gate the broker's own M1 gate mirrors, plus REG→SUB
 * alias discipline, alias-cached hot path, inbox request/reply, and
 * publishes-while-down throw.
 */
import { createServer, AddressInfo } from 'node:net';
import { describe, expect, it } from 'vitest';
import { FrameReader, decodeEnvelope, encodeFrame } from '../src/wire/frame.js';
import { decodeReg } from '../src/wire/frames.js';
import { FrameKinds, RefMode } from '../src/wire/constants.js';
import { BellowsClient } from '../src/client.js';
import { ConnectionClosedError } from '../src/errors.js';

const G = {
  hello: Buffer.from(
    '27000000010000000103000000000000100088130000e803110062656c6c6f77732d676f6c64656e2d3031',
    'hex',
  ),
  welcome: Buffer.from(
    '2f000000030000000000000000000100bebafecaefbeadde00060ff693010000110062656c6c6f77732d676f6c64656e2d3031',
    'hex',
  ),
  close: Buffer.from(
    '2900000006000000080000001f00736c6f7720636f6e73756d65723a20353132206d7367732070656e64696e67',
    'hex',
  ),
  reg: Buffer.from(
    '1800000010000000650000000e006f72646572732e63726561746564',
    'hex',
  ),
  deliver: Buffer.from(
    '2800000014000000010000006500000000000000010200000d007265706c792e696e626f782e78776f726c64',
    'hex',
  ),
};

interface MockServer {
  port: number;
  received: () => { kind: number; body: Buffer }[];
  write: (b: Buffer) => void;
  close: () => Promise<void>;
}

function startMockServer(): Promise<MockServer> {
  return new Promise((resolveServer) => {
    const reader = new FrameReader(1 << 20);
    const inbox: { kind: number; body: Buffer }[] = [];
    let clientSocket: import('node:net').Socket | undefined;
    const server = createServer((socket) => {
      clientSocket = socket;
      socket.write(G.hello); // §4: HELLO is the first bytes the server sends
      socket.on('data', (d: Buffer) => {
        reader.feed(d);
        for (let env = reader.next(); env; env = reader.next()) {
          inbox.push({ kind: env.kind, body: env.body });
          if (env.kind === FrameKinds.START) {
            socket.write(G.welcome); // §4: WELCOME completes the handshake
          }
        }
      });
    });
    server.listen(0, '127.0.0.1', () => {
      const port = (server.address() as AddressInfo).port;
      resolveServer({
        port,
        received: () => inbox,
        write: (b) => clientSocket?.write(b),
        close: () =>
          new Promise((res) => {
            clientSocket?.destroy();
            server.close(() => res());
          }),
      });
    });
  });
}

function connect(port: number): Promise<BellowsClient> {
  return BellowsClient.connect('127.0.0.1', port, { connectTimeoutMs: 3000 });
}

function drainReceived(server: MockServer): { kind: number; body: Buffer }[] {
  return server.received();
}

describe('handshake (§4)', () => {
  it('HELLO → START → WELCOME yields ServerInfo from the golden frames', async () => {
    const server = await startMockServer();
    const client = await connect(server.port);
    expect(client.info).toEqual({
      serverId: 'bellows-golden-01',
      protocolVersion: 1,
      caps: 0,
      grantedCaps: 0,
      maxPayload: 0x00100000,
      pingIntervalMs: 5000,
      pingMax: 3,
      aliasMax: 65536,
      connId: 0xdeadbeefcafebaben,
      serverTimeMs: expect.anything(),
    });
    // client's first frame after HELLO is START (kind 0x02)
    const start = drainReceived(server)[0]!;
    expect(start.kind).toBe(FrameKinds.START);
    await client.close();
    await server.close();
  });

  it('server CLOSE carries reason + message to the `closed` promise (§8)', async () => {
    const server = await startMockServer();
    const client = await connect(server.port);
    server.write(G.close); // SLOW_CONSUMER golden
    const info = await client.closed;
    expect(info.reason).toBe(8);
    expect(info.reasonName).toBe('SLOW_CONSUMER');
    expect(info.message).toContain('slow consumer');
    await server.close();
  });
});

describe('aliases + subscriptions (§5/§6)', () => {
  it('subscribe REGs the subject, publish then rides the alias hot path', async () => {
    const server = await startMockServer();
    const client = await connect(server.port);
    let got = '';
    client.subscribe('orders.created', (m) => {
      got = Buffer.from(m.payload).toString();
    });
    client.publish('orders.created', Buffer.from('first'));
    client.publish('orders.created', Buffer.from('second'));

    // wait for the frames to land server-side
    for (let i = 0; i < 50 && drainReceived(server).length < 3; i++) {
      await new Promise((r) => setTimeout(r, 10));
    }
    const frames = drainReceived(server);
    expect(frames.map((f) => f.kind)).toEqual([
      FrameKinds.START, FrameKinds.REG, FrameKinds.SUB, FrameKinds.PUB, FrameKinds.PUB,
    ]);
    const reg = decodeReg(frames[1]!.body);
    expect(reg).toEqual({ alias: 1, subject: 'orders.created' });
    // PUBs carry no subject string (alias mode 1, 12-byte fixed prefix + payload)
    expect(frames[3]!.body.length).toBe(4 + 4 + 1 + 1 + 2 + 5);
    expect(frames[4]!.body.length).toBe(4 + 4 + 1 + 1 + 2 + 6);

    // server REGs its own alias space and delivers — client resolves it
    server.write(G.reg);
    server.write(G.deliver); // sid 1, payload 'world'
    for (let i = 0; i < 50 && got === ''; i++) {
      await new Promise((r) => setTimeout(r, 10));
    }
    expect(got).toBe('world');
    await client.close();
    await server.close();
  });
});

describe('request/reply', () => {
  it('first DELIVER on the inbox sid settles the promise', async () => {
    const server = await startMockServer();
    const client = await connect(server.port);
    const pending = client.request('orders.created', Buffer.from('hello'));
    // wait for REG + SUB + PUB server-side
    for (let i = 0; i < 50 && drainReceived(server).length < 4; i++) {
      await new Promise((r) => setTimeout(r, 10));
    }
    const frames = drainReceived(server);
    expect(frames.length).toBeGreaterThanOrEqual(4);
    // inbox SUB is inline mode; REG for the publish subject follows it
    const sub = frames[1]!;
    expect(sub.kind).toBe(FrameKinds.SUB);
    expect(sub.body.readUInt8(12)).toBe(RefMode.Inline); // subjMode at offset 12
    // server answers with its alias REG + the DELIVER golden (sid 1)
    server.write(G.reg);
    server.write(G.deliver);
    const answer = await pending;
    expect(Buffer.from(answer.payload).toString()).toBe('world');
    expect(answer.replyTo).toBe('reply.inbox.x');
    await client.close();
    await server.close();
  });
});

describe('close semantics (§8 + publishes-while-down)', () => {
  it('publish after the link dies throws ConnectionClosedError, never queues', async () => {
    const server = await startMockServer();
    const client = await connect(server.port);
    server.close();
    await client.closed;
    expect(() => client.publish('orders.created')).toThrow(ConnectionClosedError);
  });

  it('keeps an error listener attached after close (late EPIPE cannot crash the host)', async () => {
    const server = await startMockServer();
    const client = await connect(server.port);
    const sock = (client as unknown as { socket: import('node:net').Socket }).socket;
    sock.emit('error', new Error('first transport failure'));
    await client.closed;
    // EventEmitter.emit('error') throws synchronously when no listener remains.
    expect(() => sock.emit('error', new Error('late EPIPE after close'))).not.toThrow();
    await server.close();
  });

  it('voluntary close() resolves `closed` with a normal exit', async () => {
    const server = await startMockServer();
    const client = await connect(server.port);
    await client.close('bye');
    const info = await client.closed;
    expect(info.reason).toBe(0);
    // the server saw a CLOSE frame first (bytes are TCP-ordered before FIN,
    // but the server's data event needs a tick to land)
    for (let i = 0; i < 50 && drainReceived(server).length < 2; i++) {
      await new Promise((r) => setTimeout(r, 10));
    }
    expect(drainReceived(server).at(-1)!.kind).toBe(FrameKinds.CLOSE);
    await server.close();
  });
});
