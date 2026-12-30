import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { consolePath } from "./client";
import type { ConsoleApplication, ConsoleConfig } from "./types";

export interface WatchSnapshot {
  version: string;
  items: ConsoleApplication[];
  signal: AbortSignal;
}

interface Options {
  config: ConsoleConfig;
  snapshot: WatchSnapshot | null;
  enabled: boolean;
  paused: boolean;
  reload: () => void;
  invalidate: () => void;
  publish: (items: ConsoleApplication[]) => void;
}

// Keep the cache local to one complete LIST. Never guess which of two
// drivers owns an application ID, or combine a replacement with an old row.
function cacheFor(items: ConsoleApplication[], namespace: string) {
  const rows = new Map(items.map((item) => [item.app_id, item]));
  const uids = new Set(items.map((item) => item.driver_uid));
  if (
    rows.size !== items.length ||
    uids.size !== items.length ||
    items.some((item) => !item.driver_uid || item.namespace !== namespace)
  )
    return null;
  return {
    rows,
    apply(data: string) {
      const { type, app } = JSON.parse(data) as {
        type: string;
        app: ConsoleApplication;
      };
      if (
        app.source !== "kubernetes" ||
        app.namespace !== namespace ||
        !app.driver_uid ||
        !app.driver_pod ||
        !app.app_id ||
        typeof app.status !== "string" ||
        typeof app.driver_logs !== "boolean"
      )
        return false;
      const previous = rows.get(app.app_id);
      if (type === "ADDED") {
        // Bound growth between full listings even in a burst of submissions.
        if (
          previous ||
          uids.has(app.driver_uid) ||
          rows.size >= items.length + 50
        )
          return false;
        uids.add(app.driver_uid);
      } else {
        if (
          previous?.driver_uid !== app.driver_uid ||
          previous.driver_pod !== app.driver_pod
        )
          return false;
        if (type === "DELETED") {
          uids.delete(app.driver_uid);
          return rows.delete(app.app_id);
        }
        if (type !== "MODIFIED") return false;
      }
      rows.set(app.app_id, app);
      return true;
    },
  };
}

export function useApplicationWatch({
  config,
  snapshot,
  enabled,
  paused,
  reload,
  invalidate,
  publish,
}: Options) {
  const { basePath, namespace } = config;
  const watching = useRef(false);
  const retryAfter = useRef(0);
  const consumed = useRef<AbortSignal | null>(null);
  const [visible, setVisible] = useState(!document.hidden);
  const [stale, setStale] = useState<AbortSignal | null>(null);
  const active = config.watchEnabled && !config.embedded && enabled;

  useEffect(() => {
    if (!active) return;
    const visibility = () => setVisible(!document.hidden);
    visibility();
    document.addEventListener("visibilitychange", visibility);
    return () => document.removeEventListener("visibilitychange", visibility);
  }, [active]);

  // The host supplies React in Airflow. Use stable hooks available there
  // and read current dialog state without reopening the stream on each render.
  const callbacks = useRef({ paused, invalidate, publish });
  useLayoutEffect(() => {
    callbacks.current = { paused, invalidate, publish };
  });

  useEffect(() => {
    if (!stale || paused || !visible) return;
    setStale(null);
    if (!stale.aborted) reload();
  }, [stale, paused, visible, reload]);

  useEffect(() => {
    if (
      !active ||
      !snapshot ||
      snapshot.signal.aborted ||
      !window.EventSource ||
      Date.now() < retryAfter.current
    )
      return;
    const { signal, items, version } = snapshot;
    function invalidateSnapshot() {
      callbacks.current.invalidate();
      setStale(signal);
    }
    if (!visible || consumed.current === signal) {
      invalidateSnapshot();
      return;
    }
    const cache = cacheFor(items, namespace);
    if (!cache) return;
    consumed.current = signal;
    const query = new URLSearchParams({ namespace, resource_version: version });
    const started = Date.now();
    let source: EventSource;
    try {
      source = new EventSource(
        consolePath(basePath, `/webserver/api/apps/watch?${query}`),
      );
    } catch {
      retryAfter.current = Date.now() + 60_000;
      return;
    }
    watching.current = true;
    let closed = false;
    let batch: number | undefined;
    function close() {
      closed = true;
      watching.current = false;
      source.close();
      window.clearTimeout(batch);
      window.clearTimeout(deadline);
    }
    function reconcile(failed: boolean) {
      if (closed || signal.aborted) return;
      close();
      // Avoid a tight list/watch loop if an intermediary repeatedly ends a
      // stream early, or Kubernetes no longer accepts this resource version.
      if (failed || Date.now() - started < 5000)
        retryAfter.current = Date.now() + 60_000;
      invalidateSnapshot();
    }
    // A buffered or stalled proxy may never deliver the server's 60s reset.
    const deadline = window.setTimeout(() => reconcile(true), 70_000);
    source.onerror = () => reconcile(true);
    source.addEventListener("fallback", () => reconcile(true));
    source.addEventListener("reset", () => reconcile(false));
    // Keep details stable and invalidate pending confirmations immediately
    // when an update arrives during a pause, even inside a coalesced batch.
    function pausedOrClosed() {
      if (closed || signal.aborted) return true;
      if (!callbacks.current.paused) return false;
      close();
      invalidateSnapshot();
      return true;
    }
    source.onmessage = ({ data }) => {
      if (pausedOrClosed()) return;
      try {
        if (!cache.apply(data)) return reconcile(true);
      } catch {
        return reconcile(true);
      }
      batch ??= window.setTimeout(() => {
        batch = undefined;
        if (!pausedOrClosed())
          callbacks.current.publish([...cache.rows.values()]);
      }, 100);
    };
    return close;
  }, [active, visible, snapshot, namespace, basePath]);

  return watching;
}
