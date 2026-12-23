import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './e2e',
  // `.pw.mjs` matches neither Vitest's include (`tests/**/*.test.ts`) nor Bun's default discovery.
  testMatch: '**/*.pw.mjs',
  timeout: 90_000,
  workers: 1,
  // Keep Playwright artifacts inside gitignored node_modules so `git status` stays clean.
  outputDir: './node_modules/.cache/bellows-ts-pw-results',
  reporter: [['list']],
  use: {
    browserName: 'chromium',
    headless: true,
  },
});
