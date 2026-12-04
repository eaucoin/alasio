/**
 * LZ4 blocks (lz4's doc/lz4_Block_format.md) as the tests read them: a decoder of the format as written, a byte at a time,
 * apart from the node agent's, which the tests check that agent's blocks with.
 */

/** `block`, an LZ4 block, decoded: an error if it is not one. */
export function lz4Decoded(block: Uint8Array): Buffer {
  const out: number[] = [];
  let at = 0;
  const length = (from: number): number => {
    let n = from;
    if (from === 15) {
      for (let more = 255; more === 255; n += more) {
        if (at >= block.length) throw new Error("the block ends within a length");
        more = block[at++]!;
      }
    }
    return n;
  };
  for (;;) {
    if (at >= block.length) throw new Error("the block ends within a sequence");
    const token = block[at++]!;
    const literals = length(token >>> 4);
    if (at + literals > block.length) throw new Error("its literals run past the block");
    for (let k = 0; k < literals; k++) out.push(block[at++]!);
    if (at === block.length) return Buffer.from(out);
    const offset = block[at]! | (block[at + 1]! << 8);
    at += 2;
    if (offset === 0 || offset > out.length) throw new Error("a match before what it decodes to");
    const match = length(token & 15) + 4;
    for (let k = 0; k < match; k++) out.push(out[out.length - offset]!);
  }
}

/**
 * An LZ4 block of LZ4's own compressor (as github.com/pierrec/lz4/v4 makes it, which gVisor's checkpoint gofer decodes
 * with) and what it holds: 300 bytes of a phrase over and over, then 300 that do not repeat, with its CRC-32.
 */
export const LZ4_REFERENCE = {
  data: Buffer.from(Array.from({ length: 600 }, (_, index) => (index < 300 ? "pages of a heap ".charCodeAt(index % 16) : (index * 7) & 0xff))),
  block: Buffer.from(
    "ff017061676573206f6620612068656170201000ff0afff1343b424950575e656c737a81888f969da4abb2b9c0c7ced5dce3eaf1f8ff060d141b222930373e454c535a61686f767d848b9299a0a7aeb5bcc3cad1d8dfe6edf4fb020910171e252c333a41484f565d646b727980878e959ca3aab1b8bfc6cdd4dbe2e9f0f7fe050c131a21282f363d444b525960676e757c838a91989fa6adb4bbc2c9d0d7dee5ecf3fa01080f161d242b323940474e555c636a71787f868d949ba2a9b0b7bec5ccd3dae1e8eff6fd040b121920272e353c434a51585f666d747b828990979ea5acb3bac1c8cfd6dde4ebf2f900070e151c232a31383f464d545b626970777e858c939aa1a8afb6bdc4cbd2d9e0e7eef5fc030a11181f262d00010be0060d141b222930373e454c535a61",
    "hex",
  ),
  crc32: 433761700,
};
