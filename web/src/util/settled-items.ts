export const SETTLE_MS = 15_000;
export const WARNING_OBSERVATIONS = 3;

/** Presentation only: timers never count as new evidence. */
export class SettledItems<T> {
  private visible = new Map<string, T>();
  private pending = new Map<
    string,
    { value: T | undefined; signature: string | undefined; deadline: number; count: number }
  >();
  private timer: ReturnType<typeof setTimeout> | undefined;

  constructor(
    private key: (value: T) => string,
    private signature: (value: T) => string,
    private publish: (values: T[]) => void,
    private immediateRemoval = false,
    private observations: number | ((value: T) => number) = WARNING_OBSERVATIONS,
  ) {}

  observe(values: T[]) {
    const incoming = new Map(values.map((value) => [this.key(value), value]));
    for (const key of new Set([
      ...this.visible.keys(),
      ...this.pending.keys(),
      ...incoming.keys(),
    ])) {
      const value = incoming.get(key);
      const signature = value === undefined ? undefined : this.signature(value);
      const visible = this.visible.get(key);
      if (
        (value === undefined && (visible === undefined || this.immediateRemoval)) ||
        (value !== undefined && visible !== undefined && signature === this.signature(visible))
      ) {
        this.pending.delete(key);
        if (value === undefined) this.visible.delete(key);
        else this.visible.set(key, value);
      } else {
        const pending = this.pending.get(key);
        this.pending.set(key, {
          value,
          signature,
          deadline:
            pending && pending.signature === signature ? pending.deadline : Date.now() + SETTLE_MS,
          count: pending && pending.signature === signature ? pending.count + 1 : 1,
        });
      }
    }
    this.settle();
  }

  private settle() {
    clearTimeout(this.timer);
    const now = Date.now();
    let next = Infinity;
    for (const [key, pending] of this.pending) {
      if (pending.value !== undefined) {
        const observations =
          typeof this.observations === 'number'
            ? this.observations
            : this.observations(pending.value);
        if (pending.count < observations) continue;
      }
      if (pending.deadline <= now) {
        if (pending.value === undefined) this.visible.delete(key);
        else this.visible.set(key, pending.value);
        this.pending.delete(key);
      } else next = Math.min(next, pending.deadline);
    }
    this.publish([...this.visible.values()]);
    if (Number.isFinite(next)) this.timer = setTimeout(() => this.settle(), next - now);
  }

  remove(key: string) {
    this.pending.delete(key);
    this.visible.delete(key);
    this.settle();
  }

  clear() {
    clearTimeout(this.timer);
    this.pending.clear();
    this.visible.clear();
    this.publish([]);
  }
}
