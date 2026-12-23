import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['tests/**/*.test.ts'],
    // Integration tests dial a real in-process TCP server; keep the timeout generous
    // so a loaded CI box does not flake the handshake.
    testTimeout: 10_000,
  },
});
