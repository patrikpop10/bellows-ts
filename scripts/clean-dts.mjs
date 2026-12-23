/**
 * Post-tsc pass: remove bare side-effect `import './transports/node-tcp.js';` lines from emitted
 * .d.ts files. Those side effects belong in runtime .js only; in .d.ts they pull node:net types
 * (via node-tcp.d.ts) into DOM-only TypeScript consumers (`types: []`). Runtime .js untouched.
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const distDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'dist');

function walk(dir) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) walk(full);
    else if (entry.name.endsWith('.d.ts')) {
      const src = fs.readFileSync(full, 'utf8');
      const cleaned = src.replace(/^import\s+['"][^'"]*node-tcp\.js['"];\s*\r?\n/gm, '');
      if (cleaned !== src) fs.writeFileSync(full, cleaned);
    }
  }
}

walk(distDir);
