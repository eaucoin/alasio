/**
 * The checksum and the compressions of the Kafka client, which reads their WebAssembly from a file
 * beside its module: a program compiled whole, or a script of one file, has no such file. This is the
 * client's own build with the WebAssembly in it, put in the other's place by the root's package.json.
 */
export * from "wasm-utils-whole/bundled";
