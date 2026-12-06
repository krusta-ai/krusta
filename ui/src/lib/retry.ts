/**
 * Calls `attempt` until it returns a value, at most `attempts` times with `delayMs`
 * between calls. Resolves to `null` when every attempt came back empty; rejects when an
 * attempt throws or `signal` aborts.
 */
export async function untilFound<T>(
  attempt: () => Promise<T | undefined>,
  attempts: number,
  delayMs: number,
  signal: AbortSignal,
): Promise<T | null> {
  for (let i = 0; i < attempts; i++) {
    if (i > 0) await sleep(delayMs, signal);
    const found = await attempt();
    if (found !== undefined) return found;
  }
  return null;
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason as Error);
      return;
    }
    const id = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    const abort = () => {
      clearTimeout(id);
      reject(signal.reason as Error);
    };
    signal.addEventListener("abort", abort, { once: true });
  });
}
