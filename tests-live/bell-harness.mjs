/**
 * Process harness for spawning REAL `bell` binaries in live and browser tests.
 * Plain .mjs so both Vitest (.live.ts tests) and Playwright (.pw.mjs tests) import it directly.
 *
 * Safety rules:
 *  - Every spawned broker gets its own fresh TMPDIR/TEMP/TMP (isolated serve machine lock).
 *  - Binds `--port 0 --ws-port 0` by default and parses actual ports from the startup banner.
 *  - Never uses --f/--force, never pkill, never signals any PID we did not spawn ourselves.
 *  - Cleanup always sends SIGCONT first (un-freezes any SIGSTOPped test broker), then graceful
 *    SIGTERM (or kill on Windows), escalating to SIGKILL after timeout, then removes temp dir.
 */
import { spawn, execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import http from 'node:http';
import { fileURLToPath, pathToFileURL } from 'node:url';

// Global registry of spawned child PIDs we own (and their temp dirs) — cleaned on process exit
// and via cleanupAllSpawned() in test afterAll hooks so even hard test timeouts never leak brokers.
const activeChildren = new Map(); // pid -> { child, tmpDir }
let exitHookInstalled = false;
function installExitHook() {
  if (exitHookInstalled) return;
  exitHookInstalled = true;
  process.on('exit', () => {
    for (const [, rec] of activeChildren) {
      try { process.kill(rec.pid, 'SIGCONT'); } catch { /* ignore */ }
      try { process.kill(rec.pid, 'SIGKILL'); } catch { /* ignore */ }
    }
  });
}
installExitHook();

export async function cleanupAllSpawned() {
  const jobs = [];
  for (const [, rec] of [...activeChildren]) {
    try { process.kill(rec.pid, 'SIGCONT'); } catch { /* ignore */ }
    if (rec.child.exitCode === null && rec.child.signalCode === null) {
      try { rec.child.kill('SIGKILL'); } catch { /* ignore */ }
    }
    try { fs.rmSync(rec.tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
    activeChildren.delete(rec.pid);
  }
  await Promise.all(jobs);
}

export const bellowsRepoDir = path.resolve(
  process.env.BELLOW_REPO_DIR ?? path.join(fileURLToPath(new URL('.', import.meta.url)), '..', '..', 'bellows'),
);

export function ensureBellBuilt() {
  if (process.env.BELL_BIN || process.env.BELL_DLL) return;
  const dll = path.join(bellowsRepoDir, 'tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll');
  if (!fs.existsSync(dll)) {
    execFileSync('dotnet', ['build', 'tools/Bellows.Cli', '-c', 'Release'], {
      cwd: bellowsRepoDir,
      stdio: 'inherit',
    });
  }
}

export function bellBaseCommand(binaryOverride) {
  if (binaryOverride) return { cmd: binaryOverride, args: [] };
  if (process.env.BELL_BIN) return { cmd: process.env.BELL_BIN, args: [] };
  if (process.env.BELL_DLL) return { cmd: 'dotnet', args: [process.env.BELL_DLL] };
  const dll = path.join(bellowsRepoDir, 'tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll');
  if (!fs.existsSync(dll)) {
    throw new Error(`bell CLI DLL not found at ${dll}; set BELL_BIN or BELLOW_REPO_DIR`);
  }
  return { cmd: 'dotnet', args: [dll] };
}

export function getJson(port, reqPath) {
  return new Promise((resolve, reject) => {
    const req = http.get({ host: '127.0.0.1', port, path: reqPath, timeout: 3000 }, (res) => {
      const parts = [];
      res.on('data', (c) => parts.push(c));
      res.on('end', () => {
        try {
          resolve(JSON.parse(Buffer.concat(parts).toString('utf8')));
        } catch (e) {
          reject(e);
        }
      });
    });
    req.on('error', reject);
    req.on('timeout', () => req.destroy(new Error('http timeout')));
  });
}

export async function waitUntil(cond, what, ms = 10_000) {
  const end = Date.now() + ms;
  while (!cond()) {
    if (Date.now() >= end) throw new Error(`Timed out waiting for: ${what}`);
    await new Promise((r) => setTimeout(r, 25));
  }
}

export async function waitHttpReady(port, timeoutMs = 10_000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    try {
      await getJson(port, '/varz');
      return;
    } catch { /* retry */ }
    await new Promise((r) => setTimeout(r, 30));
  }
  throw new Error(`broker ops port ${port} never became healthy`);
}

export async function spawnBell(opts = {}) {
  const {
    port = 0,
    wsPort = 0,
    opsPort = 0,
    token = null,
    serverId = 'bts-live',
    binaryOverride = null,
    engine = null,
    extraArgs = [],
  } = opts;

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'bts-bell-'));
  const base = bellBaseCommand(binaryOverride);
  const args = [
    ...base.args,
    'serve',
    '--port', String(port),
    '--id', serverId,
    ...(wsPort !== null && wsPort !== undefined ? ['--ws-port', String(wsPort)] : []),
    '--ops-port', String(opsPort),
    '--auth-ms', '5000',
    ...(token ? ['--token', token] : []),
    ...(engine ? ['--engine', engine] : []),
    ...extraArgs,
  ];

  const env = {
    ...process.env,
    TMPDIR: tmpDir,
    TEMP: tmpDir,
    TMP: tmpDir,
  };

  const child = spawn(base.cmd, args, {
    cwd: tmpDir,
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  activeChildren.set(child.pid, { pid: child.pid, child, tmpDir });
  let out = '';
  let err = '';
  let ports = null;
  let resolveBanner;
  const bannerPromise = new Promise((resolve) => { resolveBanner = resolve; });

  const onChunk = (chunk, isErr) => {
    const text = chunk.toString('utf8');
    if (isErr) err += text;
    else out += text;
    if (!ports) {
      const fullLine = out.match(/bell serve:[^\r\n]*(?:\r?\n)/);
      const line = fullLine ? fullLine[0] : '';
      const mOn = line.match(/on\s*:(\d+)/);
      const mOps = line.match(/ops\s*:(\d+)/);
      const mWs = line.match(/ws\s*:(\d+)/);
      if (mOn && (!wsPort || mWs) && (opsPort === -1 || mOps)) {
        ports = {
          tcp: Number(mOn[1]),
          ws: mWs ? Number(mWs[1]) : null,
          ops: mOps ? Number(mOps[1]) : null,
        };
        resolveBanner(ports);
      }
    }
  };
  child.stdout.on('data', (c) => onChunk(c, false));
  child.stderr.on('data', (c) => onChunk(c, true));

  const exitPromise = new Promise((resolve) => {
    child.once('exit', (code, signal) => resolve({ code, signal }));
  });

  try {
    await Promise.race([
      bannerPromise,
      exitPromise.then(({ code }) => {
        throw new Error(`bell exited early (code=${code}) before banner:\n${out}\n${err}`);
      }),
      new Promise((_, rej) => setTimeout(() => rej(new Error(`bell startup banner timeout:\n${out}\n${err}`)), 15_000)),
    ]);
  } catch (e) {
    try { child.kill('SIGKILL'); } catch { /* ignore */ }
    fs.rmSync(tmpDir, { recursive: true, force: true });
    throw e;
  }

  let stopped = false;

  async function stopGracefully(timeoutMs = 10_000) {
    if (stopped) return { code: child.exitCode, signal: child.signalCode };
    stopped = true;
    try { if (child.exitCode === null && child.signalCode === null) child.kill('SIGCONT'); } catch { /* ignore */ }
    if (child.exitCode === null && child.signalCode === null) {
      try {
        if (process.platform === 'win32') {
          spawn('taskkill', ['/pid', String(child.pid), '/T', '/F'], { stdio: 'ignore' });
        } else {
          child.kill('SIGTERM');
        }
      } catch { /* already dead */ }
    }
    const res = await Promise.race([
      exitPromise,
      new Promise((resolve) => setTimeout(() => resolve({ timeout: true }), timeoutMs)),
    ]);
    if (res && res.timeout) {
      try { child.kill('SIGKILL'); } catch { /* ignore */ }
      const fin = await Promise.race([exitPromise, new Promise((r) => setTimeout(r, 3000))]);
      try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
      activeChildren.delete(child.pid);
      return { code: fin && typeof fin.code === 'number' ? fin.code : -999, timedOut: true };
    }
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
    activeChildren.delete(child.pid);
    return { code: res.code, signal: res.signal };
  }

  async function forceCleanup() {
    activeChildren.delete(child.pid);
    try { if (child.exitCode === null) child.kill('SIGCONT'); } catch { /* ignore */ }
    if (child.exitCode === null && child.signalCode === null) {
      try { child.kill('SIGKILL'); } catch { /* ignore */ }
    }
    await Promise.race([exitPromise, new Promise((r) => setTimeout(r, 3000))]);
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
  }

  const handle = {
    child,
    pid: child.pid,
    ports,
    tmpDir,
    stdout: () => out,
    stderr: () => err,
    exit: exitPromise,
    stopGracefully,
    forceCleanup,
  };

  try {
    if (ports.ops !== null && opsPort !== -1) await waitHttpReady(ports.ops, 10_000);
  } catch (e) {
    await forceCleanup();
    throw e;
  }

  return handle;
}

/** Run `bell` CLI verb (`sub`/`pub`/`req`/`ping`) to completion with captured stdout/stderr. */
export function runBellCli(subcommandArgs, { token, binaryOverride, timeoutMs = 15_000, envExtra } = {}) {
  const base = bellBaseCommand(binaryOverride);
  const args = [...base.args, ...subcommandArgs, ...(token ? ['--token', token] : [])];
  return new Promise((resolve, reject) => {
    const child = spawn(base.cmd, args, {
      stdio: ['ignore', 'pipe', 'pipe'],
      env: { ...process.env, ...(envExtra || {}) },
    });
    let out = '', err = '';
    child.stdout.on('data', (c) => { out += c.toString('utf8'); });
    child.stderr.on('data', (c) => { err += c.toString('utf8'); });
    const timer = setTimeout(() => {
      try { child.kill('SIGKILL'); } catch { /* ignore */ }
      reject(new Error(`bell CLI timed out: ${subcommandArgs.join(' ')}\nstdout=${out}\nstderr=${err}`));
    }, timeoutMs);
    child.once('error', (e) => { clearTimeout(timer); reject(e); });
    child.once('exit', (code) => {
      clearTimeout(timer);
      resolve({ code, stdout: out, stderr: err });
    });
  });
}

/** Spawn a long-running bell CLI verb (e.g. `sub`) and return stdout accessor + killer. */
export function spawnBellCli(subcommandArgs, opts = {}) {
  const base = bellBaseCommand(opts.binaryOverride);
  const args = [...base.args, ...subcommandArgs, ...(opts.token ? ['--token', opts.token] : [])];
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'bts-cli-'));
  const child = spawn(base.cmd, args, {
    cwd: tmpDir,
    stdio: ['ignore', 'pipe', 'pipe'],
    env: { ...process.env, TMPDIR: tmpDir, TEMP: tmpDir, TMP: tmpDir },
  });
  let out = '', err = '';
  child.stdout.on('data', (c) => { out += c.toString('utf8'); });
  child.stderr.on('data', (c) => { err += c.toString('utf8'); });
  activeChildren.set(child.pid, { pid: child.pid, child, tmpDir });
  const exitP = new Promise((resolve) => child.once('exit', (code) => resolve(code)));
  return {
    child,
    pid: child.pid,
    stdout: () => out,
    stderr: () => err,
    exit: exitP,
    async stop() {
      activeChildren.delete(child.pid);
      if (child.exitCode === null && child.signalCode === null) {
        try { child.kill('SIGTERM'); } catch { /* ignore */ }
      }
      await Promise.race([exitP, new Promise((r) => setTimeout(r, 3000))]);
      if (child.exitCode === null && child.signalCode === null) {
        try { child.kill('SIGKILL'); } catch { /* ignore */ }
      }
      fs.rmSync(tmpDir, { recursive: true, force: true });
    },
  };
}

export function tarballToFileUrl(tarballPath) {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'bts-tar-'));
  execFileSync('tar', ['-xzf', tarballPath, '-C', tmp], { stdio: 'pipe' });
  const distDir = path.join(tmp, 'package', 'dist');
  if (fs.existsSync(distDir)) {
    for (const f of fs.readdirSync(distDir)) {
      if (f.endsWith('.js')) {
        const fp = path.join(distDir, f);
        const txt = fs.readFileSync(fp, 'utf8').replace(/\n\/\/# sourceMappingURL=.*$/g, '');
        fs.writeFileSync(fp, txt);
      }
    }
    const wireDir = path.join(distDir, 'wire');
    if (fs.existsSync(wireDir)) {
      for (const f of fs.readdirSync(wireDir)) {
        if (f.endsWith('.js')) {
          const fp = path.join(wireDir, f);
          fs.writeFileSync(fp, fs.readFileSync(fp, 'utf8').replace(/\n\/\/# sourceMappingURL=.*$/g, ''));
        }
      }
    }
  }
  const entry = path.join(tmp, 'package', 'dist', 'index.js');
  return { url: pathToFileURL(entry).href, dir: tmp };
}
