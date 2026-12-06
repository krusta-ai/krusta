import { useEffect, useState } from "react";

/**
 * The current time in milliseconds, refreshed every `intervalMs` while `active`. It can
 * lag behind by one interval.
 */
export function useNow(intervalMs: number, active = true): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!active) return;
    const id = window.setInterval(() => {
      setNow(Date.now());
    }, intervalMs);
    return () => {
      window.clearInterval(id);
    };
  }, [intervalMs, active]);
  return now;
}
