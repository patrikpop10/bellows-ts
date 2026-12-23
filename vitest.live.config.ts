import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // Separate `.live.ts` extension in tests-live/ so default `vitest run` and `bun test`
    // never discover live-broker tests. File parallelism off for clean broker restarts.
    include: ['tests-live/**/*.live.ts'],
    testTimeout: 45_000,
    hookTimeout: 45_000,
    fileParallelism: false,
    onConsoleLog(log) {
      // The pre-0.2.0 vendored 0.1.0 tarball shipped sourcemaps without src/ — benign noise.
      if (log.startsWith('Sourcemap for')) return false;
      return true;
    },
  },
});
