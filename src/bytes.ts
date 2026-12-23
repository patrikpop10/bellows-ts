/**
 * Byte allocation / copy helpers that never import node:buffer.
 *
 * On Node and Bun `globalThis.Buffer` exists natively: we return real `Buffer`
 * instances from codecs so existing Node/Bun callers keep exact runtime behaviour
 * (`Buffer.isBuffer(payload)`, `payload.toString('utf8')`, `.readUInt*`, etc. — all
 * Buffers are Uint8Arrays too, so TypeScript signatures use `Uint8Array`).
 *
 * In browsers `globalThis.Buffer` is undefined: we return plain `Uint8Array` with
 * zero polyfills and zero bundler external shims. Accessing `Buffer` ONLY via a
 * `globalThis` property lookup guarantees bundlers never try to inject a polyfill.
 */

interface BufferLikeCtor {
  alloc(size: number): Uint8Array;
  from(data: Uint8Array): Uint8Array;
}

function nodeBufferCtor(): BufferLikeCtor | undefined {
  const b = (globalThis as unknown as { Buffer?: unknown }).Buffer;
  if (
    b &&
    typeof (b as BufferLikeCtor).alloc === 'function' &&
    typeof (b as BufferLikeCtor).from === 'function'
  ) {
    return b as BufferLikeCtor;
  }
  return undefined;
}

/** Fresh zero-filled bytes (Buffer.alloc on Node/Bun, Uint8Array in browsers). */
export function allocBytes(size: number): Uint8Array {
  const b = nodeBufferCtor();
  return b ? b.alloc(size) : new Uint8Array(size);
}

/** Defensive copy of a byte view (never aliases caller memory). */
export function copyBytes(src: Uint8Array): Uint8Array {
  const b = nodeBufferCtor();
  // Buffer.from(Uint8Array) copies contents (unlike Buffer.slice, which is a view).
  return b ? b.from(src) : src.slice();
}
