// Structural types of a Durable Object namespace; the real one fits them.

export interface DurableObjectIdLike {
  toString(): string;
}

export interface DurableObjectNamespaceLike<Id extends DurableObjectIdLike, Stub> {
  idFromName(name: string): Id;
  get(id: Id): Stub;
}

export interface WakeAllResult {
  woken: number;
  failed: { id: string; error: string }[];
}

const ERROR_MAX = 1000;

/**
 * Wakes Durable Objects so each connects to Herdlake, for objects that hold
 * data written before the SDK was added. Strings are names (idFromName). By
 * default each stub's `herdlakeWake()` is called, which the class defines as
 * `herdlakeWake() { return this.hl.sync(); }`. Never throws for one object:
 * failures are listed by the id or name given.
 */
export async function wakeAll<Id extends DurableObjectIdLike, Stub>(
  ns: DurableObjectNamespaceLike<Id, Stub>,
  ids: (Id | string)[],
  opts: { concurrency?: number; call?: (stub: Stub) => Promise<unknown> } = {},
): Promise<WakeAllResult> {
  const concurrency = Math.max(1, Math.floor(opts.concurrency ?? 16));
  const call = opts.call ?? ((stub: Stub) => (stub as any).herdlakeWake());
  const out: WakeAllResult = { woken: 0, failed: [] };
  let next = 0;
  const worker = async (): Promise<void> => {
    while (next < ids.length) {
      const given = ids[next++]!;
      let label = typeof given === "string" ? given : "";
      try {
        if (typeof given !== "string") label = given.toString();
        const id = typeof given === "string" ? ns.idFromName(given) : given;
        await call(ns.get(id));
        out.woken++;
      } catch (e) {
        const message = e instanceof Error ? e.message : String(e);
        out.failed.push({ id: label, error: message.slice(0, ERROR_MAX) });
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, ids.length) }, worker));
  return out;
}
