import { useSyncExternalStore } from "react";
import type { ConsoleApplication } from "./types";

// One clock for visible timers. A tick updates only active durations and snapshot ages.
const listeners = new Set<() => void>();
let timer: number | undefined;
let now = Date.now();
function tick() {
  now = Date.now();
  for (const listener of listeners) listener();
}
function schedule() {
  window.clearInterval(timer);
  if (!document.hidden) {
    tick();
    timer = window.setInterval(tick, 1000);
  }
}
function subscribe(listener: () => void) {
  listeners.add(listener);
  if (listeners.size === 1) {
    document.addEventListener("visibilitychange", schedule);
    schedule();
  }
  return () => {
    listeners.delete(listener);
    if (!listeners.size) {
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", schedule);
    }
  };
}
export function useClock() {
  return useSyncExternalStore(subscribe, () => now);
}

function elapsed(start: number, end: number) {
  const total = Math.floor((end - start) / 1000);
  if (!Number.isFinite(total) || total < 0) return "—";
  const hours = Math.floor(total / 3600);
  const minutes = Math.floor(total / 60) % 60;
  const seconds = total % 60;
  return `${hours ? hours + "h " : ""}${hours || minutes ? minutes + "m " : ""}${seconds}s`;
}

function Running({ start }: { start: number }) {
  return <>{elapsed(start, useClock())}</>;
}

export function Duration({ app }: { app: ConsoleApplication }) {
  const start = Date.parse(app.started_at ?? "");
  if (!Number.isFinite(start)) return <>—</>;
  if (app.finished_at)
    return <>{elapsed(start, Date.parse(app.finished_at))}</>;
  return app.status === "Running" ? <Running start={start} /> : <>—</>;
}
