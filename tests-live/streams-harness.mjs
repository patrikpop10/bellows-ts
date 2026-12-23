/**
 * Harness for spawning a REAL `bstreams serve` sidecar in live tests (docs/STREAMS.md §7.2).
 * Builds tools/Bellows.Streams once (or uses BSTREAMS_BIN if set), gives every daemon a private
 * temp data/config dir, and cleans up ONLY PIDs/temp dirs this process spawned.
 */
import { spawn, execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { bellowsRepoDir } from './bell-harness.mjs';

const active = new Map(); // pid -> { child, tmpDir }
let exitHook = false;
function installExitHook() {
  if (exitHook) return;
  exitHook = true;
  process.on('exit', () => {
    for (const [, rec] of active) {
      try { process.kill(rec.pid, 'SIGCONT'); } catch { /* ignore */ }
      try { process.kill(rec.pid, 'SIGKILL'); } catch { /* ignore */ }
    }
  });
}
installExitHook();

function streamsExecutable() {
  const exe = process.platform === 'win32' ? 'bstreams.exe' : 'bstreams';
  return path.join(bellowsRepoDir, 'tools/Bellows.Streams/bin/Release/net11.0', exe);
}

export function buildStreamsCli() {
  if (process.env.BSTREAMS_BIN) return process.env.BSTREAMS_BIN;
  execFileSync('dotnet', ['build', 'tools/Bellows.Streams', '-c', 'Release'], {
    cwd: bellowsRepoDir,
    stdio: 'pipe',
  });
  return streamsExecutable();
}

export async function spawnStreamsDaemon({ bellPort, config, apiToken, token, extraArgs = [] }) {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'bts-streams-'));
  const tmpTmp = path.join(tmpDir, 'tmp');
  const dataDir = path.join(tmpDir, 'data');
  fs.mkdirSync(tmpTmp, { recursive: true });
  fs.mkdirSync(dataDir, { recursive: true });
  const configPath = path.join(tmpDir, 'streams.json');
  fs.writeFileSync(configPath, JSON.stringify(config, null, 2));

  const exe = process.env.BSTREAMS_BIN ?? buildStreamsCli();
  const args = [
    'serve',
    '--data', dataDir,
    '--connect', `127.0.0.1:${bellPort}`,
    '--config', configPath,
    ...(apiToken ? ['--api-token', apiToken] : []),
    ...(token ? ['--token', token] : []),
    ...extraArgs,
  ];
  const cmd = exe;
  const child = spawn(cmd, args, {
    cwd: tmpDir,
    env: { ...process.env, TMPDIR: tmpTmp, TEMP: tmpTmp, TMP: tmpTmp },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  active.set(child.pid, { pid: child.pid, child, tmpDir });
  let out = '';
  let err = '';
  child.stdout.on('data', (c) => { out += c.toString('utf8'); });
  child.stderr.on('data', (c) => { err += c.toString('utf8'); });
  const exit = new Promise((resolve) => child.once('exit', (code, signal) => resolve({ code, signal })));

  const cleanupDir = () => {
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
    active.delete(child.pid);
  };

  return {
    child,
    pid: child.pid,
    tmpDir,
    dataDir,
    configPath,
    stdout: () => out,
    stderr: () => err,
    exit,
    async stopGracefully(timeoutMs = 5000) {
      if (child.exitCode === null && child.signalCode === null) {
        try { child.kill('SIGTERM'); } catch { /* ignore */ }
      }
      const res = await Promise.race([
        exit,
        new Promise((resolve) => setTimeout(() => resolve({ timeout: true }), timeoutMs)),
      ]);
      if (res && res.timeout) {
        try { child.kill('SIGKILL'); } catch { /* ignore */ }
        await Promise.race([exit, new Promise((r) => setTimeout(r, 2000))]);
      }
      cleanupDir();
      return res;
    },
    async forceCleanup() {
      try { child.kill('SIGCONT'); } catch { /* ignore */ }
      if (child.exitCode === null && child.signalCode === null) {
        try { child.kill('SIGKILL'); } catch { /* ignore */ }
      }
      await Promise.race([exit, new Promise((r) => setTimeout(r, 3000))]);
      cleanupDir();
    },
  };
}

export async function cleanupAllStreams() {
  for (const [, rec] of [...active]) {
    try { process.kill(rec.pid, 'SIGCONT'); } catch { /* ignore */ }
    if (rec.child.exitCode === null && rec.child.signalCode === null) {
      try { rec.child.kill('SIGKILL'); } catch { /* ignore */ }
    }
    try { fs.rmSync(rec.tmpDir, { recursive: true, force: true }); } catch { /* ignore */ }
    active.delete(rec.pid);
  }
}
