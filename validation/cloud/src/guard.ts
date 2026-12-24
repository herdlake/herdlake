const PREFIX = "herdlake-test-";

/** Throws unless the resource was created by these tests. */
export function assertTestName(name: string): void {
  if (!name.startsWith(PREFIX) || name.length === PREFIX.length) {
    throw new Error(`refusing to touch "${name}": the name must start with ${PREFIX}`);
  }
}

/** Sliding window limiter. The Cloudflare API limit is shared by the whole user. */
export class ApiBudget {
  #calls: number[] = [];
  #max: number;
  #windowMs: number;

  constructor(max = 360, windowMs = 300_000) {
    this.#max = max;
    this.#windowMs = windowMs;
  }

  async take(): Promise<void> {
    for (;;) {
      const now = performance.now();
      this.#calls = this.#calls.filter((t) => now - t < this.#windowMs);
      if (this.#calls.length < this.#max) {
        this.#calls.push(now);
        return;
      }
      await new Promise((r) => setTimeout(r, this.#calls[0] + this.#windowMs - now + 1));
    }
  }
}
