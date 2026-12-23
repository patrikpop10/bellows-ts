#!/usr/bin/env node
/**
 * Package & TypeScript compatibility gate for `bellows-ts` (runs in CI job `package-compat` and locally
 * via `npm run test:package`).
 *
 * Verifies on the REAL packed tarball installed into fresh temp consumers (no repo path shortcuts):
 *  1. Tarball contents only dist/ + README.md + package.json; zero runtime dependencies.
 *  2. Node TS consumer (`moduleResolution: NodeNext`) typechecks `bellows-ts` and `bellows-ts/node`.
 *  3. Browser TS consumer (`moduleResolution: Bundler`, `lib: ES2022+DOM`, `types: []` = NO @types/node
 *     available, `skipLibCheck: false`) typechecks `bellows-ts` and `bellows-ts/browser`, including
 *     passing native DOM `WebSocket` factory into `webSocketFactory` (structural WebSocketLike check).
 *  4. Node ESM runtime resolution of `'bellows-ts'` from the installed tarball connects TCP to a mock
 *     broker (proves default Node condition loads TCP transport), and `'bellows-ts/browser'` loads cleanly.
 *  5. Packed tarball size budget (< 200 KiB — catches accidental test/src/node_modules leaks).
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const tscBin = path.join(repoRoot, 'node_modules', 'typescript', 'bin', 'tsc');
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'bts-pkg-compat-'));

function run(cmd, args, cwd) {
  try {
    const out = execFileSync(cmd, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
    return out;
  } catch (e) {
    console.error(`command failed: ${cmd} ${args.join(' ')}\n${e.stdout ?? ''}\n${e.stderr ?? ''}`);
    process.exit(1);
  }
}

try {
  const packOut = run('npm', ['pack', '--ignore-scripts', '--pack-destination', tmp], repoRoot);
  const tgzName = packOut.trim().split('\n').pop().trim();
  const tgz = path.join(tmp, tgzName);
  const sizeKb = fs.statSync(tgz).size / 1024;
  console.log(`tarball size: ${sizeKb.toFixed(1)} KiB`);
  if (sizeKb > 200) throw new Error(`tarball unexpectedly large: ${sizeKb} KiB (> 200 KiB budget)`);

  const listing = run('tar', ['-tzf', tgz], tmp).trim().split('\n').filter(Boolean);
  for (const entry of listing) {
    if (entry.endsWith('/')) continue;
    const ok = entry === 'package/package.json' || entry === 'package/README.md' || entry === 'package/LICENSE' || entry.startsWith('package/dist/');
    if (!ok) throw new Error(`unexpected file in npm tarball: ${entry}`);
  }
  const pkgJson = JSON.parse(run('tar', ['-xzOf', tgz, 'package/package.json'], tmp));
  if (pkgJson.dependencies && Object.keys(pkgJson.dependencies).length > 0) {
    throw new Error(`package must have zero runtime dependencies, got ${JSON.stringify(pkgJson.dependencies)}`);
  }
  if (pkgJson.engines?.node !== '>=20' || pkgJson.engines?.bun !== '>=1.0') {
    throw new Error(`engines changed unexpectedly: ${JSON.stringify(pkgJson.engines)}`);
  }
  console.log('PASS tarball contents clean, zero runtime dependencies, engines unchanged');

  // Consumer A: NodeNext + Node types
  const nodeApp = path.join(tmp, 'node-consumer');
  fs.mkdirSync(path.join(nodeApp, 'src'), { recursive: true });
  fs.writeFileSync(
    path.join(nodeApp, 'package.json'),
    JSON.stringify(
      { name: 'node-consumer', private: true, type: 'module', dependencies: { 'bellows-ts': `file:${tgz}` } },
      null,
      2,
    ),
  );
  fs.writeFileSync(
    path.join(nodeApp, 'tsconfig.json'),
    JSON.stringify(
      {
        compilerOptions: {
          target: 'ES2022',
          module: 'NodeNext',
          moduleResolution: 'NodeNext',
          strict: true,
          noEmit: true,
          lib: ['ES2022'],
          types: ['node'],
          typeRoots: [path.join(repoRoot, 'node_modules', '@types')],
        },
        include: ['src'],
      },
      null,
      2,
    ),
  );
  fs.writeFileSync(
    path.join(nodeApp, 'src/main.ts'),
    `import { BellowsClient, ProtocolViolationError } from 'bellows-ts';
import { BellowsClient as NodeClient } from 'bellows-ts/node';
import { StreamsClient } from 'bellows-ts/streams';
import type { ClientOptions, BellowsMessage, Transport } from 'bellows-ts';

const opts: ClientOptions = { autoReconnect: true, token: 't' };
async function demo() {
  const c: BellowsClient = await BellowsClient.connect('127.0.0.1', 4222, opts);
  const m: BellowsMessage = await c.request('a', new Uint8Array([1]));
  c.publish('b', m.payload);
  const streams = new StreamsClient(c, { apiToken: 'api' });
  await streams.info(1000);
  c.close();
  const w = await NodeClient.connect('ws://127.0.0.1:4225/bwp', { autoReconnect: false });
  w.close();
}
void demo; void ProtocolViolationError;
`,
  );
  run('npm', ['install', '--ignore-scripts', '--no-audit', '--no-fund'], nodeApp);
  run(process.execPath, [tscBin, '-p', 'tsconfig.json'], nodeApp);
  console.log('PASS NodeNext TypeScript consumer typechecks (bellows-ts and bellows-ts/node)');

  // Consumer B: Bundler + DOM, ZERO @types/node (`types: []`), skipLibCheck false
  const webApp = path.join(tmp, 'browser-consumer');
  fs.mkdirSync(path.join(webApp, 'src'), { recursive: true });
  fs.writeFileSync(
    path.join(webApp, 'package.json'),
    JSON.stringify(
      { name: 'browser-consumer', private: true, type: 'module', dependencies: { 'bellows-ts': `file:${tgz}` } },
      null,
      2,
    ),
  );
  fs.writeFileSync(
    path.join(webApp, 'tsconfig.json'),
    JSON.stringify(
      {
        compilerOptions: {
          target: 'ES2022',
          module: 'ESNext',
          moduleResolution: 'Bundler',
          strict: true,
          noEmit: true,
          lib: ['ES2022', 'DOM'],
          types: [],
          skipLibCheck: false,
        },
        include: ['src'],
      },
      null,
      2,
    ),
  );
  fs.writeFileSync(
    path.join(webApp, 'src/main.ts'),
    `import { BellowsClient, type ClientOptions } from 'bellows-ts';
import { BellowsClient as ExplicitBrowserClient } from 'bellows-ts/browser';
import { StreamsClient } from 'bellows-ts/streams';

const opts: ClientOptions = {
  autoReconnect: true,
  // Native DOM WebSocket must be structurally compatible with WebSocketLike
  webSocketFactory: (url: string, protocols?: string | string[]) => new WebSocket(url, protocols),
};
async function run() {
  const c = await BellowsClient.connect('/bwp', opts);
  const c2 = await ExplicitBrowserClient.connect('ws://example.test:4225/bwp', opts);
  const payload: Uint8Array = new Uint8Array([1, 2, 3]);
  c.publish('subject', payload);
  const streams = new StreamsClient(c);
  streams.ack('S', 'C', 1n);
  await c.close();
  await c2.close();
}
void run;
`,
  );
  run('npm', ['install', '--ignore-scripts', '--no-audit', '--no-fund'], webApp);
  run(process.execPath, [tscBin, '-p', 'tsconfig.json'], webApp);
  console.log('PASS Bundler DOM-only TypeScript consumer typechecks with types:[] and skipLibCheck:false (DOM WebSocket satisfies WebSocketLike)');

  // Node runtime ESM import from installed tarball in nodeApp
  const runtimeCheck = `
import { createServer } from 'node:net';
import { BellowsClient } from 'bellows-ts';
import * as BrowserEntry from 'bellows-ts/browser';
import * as NodeEntry from 'bellows-ts/node';
import * as StreamsEntry from 'bellows-ts/streams';
if (typeof BellowsClient.connect !== 'function' || BrowserEntry.BellowsClient !== BellowsClient || typeof NodeEntry.BellowsClient !== 'function' || typeof StreamsEntry.StreamsClient !== 'function') {
  throw new Error('exports mismatch across entry points');
}
function frame(kind, body) { const b = Buffer.alloc(8); b.writeUInt32LE(body.length + 4, 0); b.writeUInt16LE(kind, 4); return Buffer.concat([b, body]); }
function str(s) { const b = Buffer.from(s); const l = Buffer.alloc(2); l.writeUInt16LE(b.length); return Buffer.concat([l, b]); }
const hf = Buffer.alloc(16); hf[0]=1; hf[1]=3; hf.writeUInt32LE(1048576, 6); hf.writeUInt32LE(5000, 10); hf.writeUInt16LE(1000, 14);
const h = frame(1, Buffer.concat([hf, str('pkg')]));
const wf = Buffer.alloc(24); wf.writeUInt32LE(65536, 4);
const w = frame(3, Buffer.concat([wf, str('pkg')]));
const srv = createServer(sock => {
  sock.write(h);
  let buf = Buffer.alloc(0);
  sock.on('data', d => { buf = Buffer.concat([buf, d]); while (buf.length >= 8) { const fl = buf.readUInt32LE(0); if (buf.length < 4 + fl) break; const kind = buf.readUInt16LE(4); buf = buf.subarray(4 + fl); if (kind === 2) sock.write(w); } });
});
await new Promise(r => srv.listen(0, '127.0.0.1', r));
const port = srv.address().port;
const c = await BellowsClient.connect('127.0.0.1', port, { heartbeat: false });
if (c.state !== 'open') throw new Error('expected open after TCP handshake from tarball import');
await c.close();
srv.close();
console.log('PASS Node ESM runtime resolution from tarball: default entry connects TCP; browser & node subpath exports load');
`;
  fs.writeFileSync(path.join(nodeApp, 'run.mjs'), runtimeCheck);
  run(process.execPath, ['run.mjs'], nodeApp);

  console.log('package-compat-check: ALL PASS');
} finally {
  fs.rmSync(tmp, { recursive: true, force: true });
}
