import { type Clock, Duration, Effect } from "effect";

// Everything a test's processes ask of others, done one at a time, in an order drawn from a seed: each call waits until it is
// drawn, and its answer until it is drawn again, so what others do may come before either; a process may end with calls of
// its on their way, done or never done. Time passes only as nothing else is drawn. So one seed is one order, found again.

/** What waits to be drawn: whose it is, null of what runs on whatever process ends; what it is; and what drawing it does. */
interface Waiting {
  readonly of: number | null;
  readonly said: string;
  readonly draw: () => void;
}

/** What waits for a time. */
interface Timer extends Waiting {
  readonly at: number;
}

/** How far ahead of what waits to be drawn time may run: less than any time that says another has ended. */
const AHEAD_MS = 1_000;

export class Orders {
  now = Date.parse("2026-01-01T00:00:00Z");
  /** What was drawn, in order. */
  readonly said: string[] = [];
  private waiting: Waiting[] = [];
  private timers: Timer[] = [];
  private drawn = 0;
  private awaited: { readonly what: RegExp; readonly drawn: number; readonly act: () => void }[] = [];
  private readonly due: { readonly at: number; readonly act: () => void }[] = [];
  private readonly ended = new Set<number>();
  private state: number;

  constructor(seed: number) {
    this.state = seed >>> 0;
  }

  /** A number from 0 up to 1, the next of the seed's (mulberry32). */
  random(): number {
    this.state = (this.state + 0x6d2b79f5) >>> 0;
    let t = this.state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  }

  /** One of `of`. */
  one<A>(of: readonly A[]): A {
    return of[Math.floor(this.random() * of.length)]!;
  }

  /** Has `draw` done in its turn, whatever process ends. */
  later(said: string, draw: () => void): void {
    this.waiting.push({ of: null, said, draw });
  }

  /** Has `draw` done once `ms` have passed, whatever process ends. */
  after(ms: number, said: string, draw: () => void): void {
    this.timers.push({ of: null, said, draw, at: this.now + ms });
  }

  /** Has `act` done once `drawn` more are drawn: anywhere among what is done, however little time that takes. */
  among(drawn: number, act: () => void): void {
    this.due.push({ at: this.drawn + drawn, act });
  }

  /** Has `act` done just after, or `drawn` more drawn after, the first drawn that `what` matches. */
  upon(what: RegExp, drawn: number, act: () => void): void {
    this.awaited.push({ what, drawn, act });
  }

  /** A call of the process `of`: `act`, done in its turn, is given what answers it, now or later, and its answer is heard in its turn. */
  call<A, E>(of: number, said: string, act: (answer: (with_: Effect.Effect<A, E>) => void) => void): Effect.Effect<A, E> {
    return Effect.callback<A, E>((resume) => {
      this.waiting.push({ of, said: `${of} ${said}`, draw: () => act((with_) => this.waiting.push({ of, said: `${of} hears of: ${said}`, draw: () => resume(with_) })) });
    });
  }

  /** The time as the process `of` has it, each of its sleeps ended in its turn. */
  clock(of: number): Clock.Clock {
    const orders = this;
    const nanos = () => BigInt(orders.now) * 1_000_000n;
    return {
      currentTimeMillisUnsafe: () => orders.now,
      currentTimeMillis: Effect.sync(() => orders.now),
      currentTimeNanosUnsafe: nanos,
      currentTimeNanos: Effect.sync(nanos),
      monotonicTimeNanosUnsafe: nanos,
      monotonicTimeNanos: Effect.sync(nanos),
      sleep: (duration) =>
        Effect.callback<void>((resume) => {
          const ms = Duration.toMillis(duration);
          if (!Number.isFinite(ms)) return;
          const timer: Timer = { of, said: "", at: orders.now + ms, draw: () => resume(Effect.void) };
          orders.timers.push(timer);
          return Effect.sync(() => void (orders.timers = orders.timers.filter((each) => each !== timer)));
        }),
    };
  }

  /** Ends the process `of` where it is: it does and hears nothing more, but each call of its on its way may be done yet, or not. */
  end(of: number): void {
    this.said.push(`${of} ENDS`);
    this.ended.add(of);
    this.timers = this.timers.filter((each) => each.of !== of);
    this.waiting = this.waiting.flatMap((each) => (each.of !== of ? [each] : each.said.includes("hears of") || this.random() < 0.5 ? [] : [{ ...each, of: null }]));
  }

  /** Draws what comes next: false where nothing waits. */
  private draw(): boolean {
    this.waiting = this.waiting.filter(({ of }) => of === null || !this.ended.has(of));
    this.timers = this.timers.filter(({ of }) => of === null || !this.ended.has(of));
    const next = this.timers.reduce((least, { at }) => Math.min(least, at), Number.POSITIVE_INFINITY);
    if (this.waiting.length === 0 || (next <= this.now + AHEAD_MS && this.random() < 0.1)) {
      if (next === Number.POSITIVE_INFINITY) return false;
      const timer = this.one(this.timers.filter(({ at }) => at === next));
      this.now = Math.max(this.now, next);
      this.timers = this.timers.filter((each) => each !== timer);
      if (timer.said !== "") this.said.push(timer.said);
      timer.draw();
      return true;
    }
    const drawn = this.one(this.waiting);
    this.waiting = this.waiting.filter((each) => each !== drawn);
    this.said.push(drawn.said);
    for (const { drawn: more, act } of this.awaited.filter(({ what }) => what.test(drawn.said))) this.among(1 + more, act);
    this.awaited = this.awaited.filter(({ what }) => !what.test(drawn.said));
    drawn.draw();
    return true;
  }

  /** Draws until `done`, what each drawn leads its process to done before the next: false where nothing waits, or after `most` drawn, first. */
  async until(done: () => boolean, most = 50_000): Promise<boolean> {
    for (let n = 0; n < most; n += 1) {
      // What a process does between its calls is done within a few turns of the event loop.
      for (let turn = 0; turn < 3; turn += 1) await new Promise((resolve) => setImmediate(resolve));
      if (done()) return true;
      this.drawn += 1;
      for (const { at, act } of this.due) if (at === this.drawn) act();
      if (!this.draw()) return false;
    }
    return false;
  }
}
