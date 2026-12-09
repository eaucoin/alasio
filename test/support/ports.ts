/**
 * A port of the loopback for a test's stand-in that nothing listens on until the test does, never one found free by
 * listening and closing, which another test file's process run beside may take in between. The port is held by a
 * listener of 127.0.0.1 for as long as the test uses it, and the stand-in is reached, or refused, at another address of
 * the loopback on that port, HELD_HOST, which no other test listens on: no other process can take the port there while
 * it is held, as the kernel gives no listener of 127.0.0.1 a port held there and refuses one of every address on it.
 */
import { once } from "node:events";
import { type AddressInfo, createServer } from "node:net";

/** The address of the loopback a held port's stand-in is at. */
export const HELD_HOST = "127.0.0.3";

/** A held port, as the module says: its host and port, and how the test lets it go once done with it. */
export interface HeldPort {
  readonly host: string;
  readonly port: number;
  readonly release: () => Promise<void>;
}

/** A port held as the module says, at HELD_HOST, nothing listening on it there until the test does. */
export async function heldPort(): Promise<HeldPort> {
  const holder = createServer();
  holder.listen(0, "127.0.0.1");
  await once(holder, "listening");
  // A server listening on a TCP port has an address of its own.
  const { port } = holder.address() as AddressInfo;
  return { host: HELD_HOST, port, release: () => new Promise<void>((resolve) => holder.close(() => resolve())) };
}
