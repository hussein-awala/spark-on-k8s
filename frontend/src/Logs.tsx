import {
  memo,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { consolePath, errorMessage } from "./client";
import { LogExcerpt, downloadText } from "./LogExcerpt";
import { Icon } from "./icons";
import type { ConsoleConfig, ConsoleTransport } from "./types";
import "./logSearch.css";

export const MAX_LOG_LINES = 10_000;
type ConnectionState = "connecting" | "live" | "closed" | "error";
interface LogLine {
  number: number;
  text: string;
}

function searchLines(lines: LogLine[], query: string, context: boolean) {
  const matches: LogLine[] = [];
  if (!query) return { matches, visible: lines };
  const needle = query.toLowerCase();
  const visible: LogLine[] = [];
  let next = 0;
  for (let i = 0; i < lines.length; i++) {
    if (!lines[i].text.toLowerCase().includes(needle)) continue;
    matches.push(lines[i]);
    if (context) {
      // Overlapping neighborhoods contribute each line only once.
      next = Math.max(next, i - 2);
      while (next <= i + 2 && next < lines.length) visible.push(lines[next++]);
    }
  }
  return { matches, visible: context ? visible : matches };
}

// Group by original line number so eviction and filtering don't shift every
// block. The browser only needs to lay out text in changed blocks each frame.
const BLOCK_SIZE = 128;
function logColumns(lines: LogLine[], active?: LogLine) {
  const blocks: { id: number; lines: LogLine[] }[] = [];
  for (const line of lines) {
    const id = Math.floor((line.number - 1) / BLOCK_SIZE);
    const block = blocks.at(-1);
    if (block?.id === id) block.lines.push(line);
    else blocks.push({ id, lines: [line] });
  }
  const selectedBlock = active && Math.floor((active.number - 1) / BLOCK_SIZE);
  const column = (numbers: boolean) =>
    blocks.map((block, index) => (
      <LogBlock
        key={block.id}
        lines={block.lines}
        last={index === blocks.length - 1}
        numbers={numbers}
        active={!numbers && block.id === selectedBlock ? active : undefined}
      />
    ));
  return { numbers: column(true), text: column(false) };
}

function logText(lines: LogLine[]) {
  return lines.map((line) => line.text).join("\n");
}

const LogBlock = memo(
  function LogBlock({
    lines,
    numbers,
    last,
    active,
  }: {
    lines: LogLine[];
    numbers: boolean;
    last: boolean;
    active?: LogLine;
  }) {
    if (active) {
      const index = lines.indexOf(active);
      return (
        <span>
          {index > 0 && logText(lines.slice(0, index)) + "\n"}
          <mark>{active.text}</mark>
          {index < lines.length - 1 && "\n" + logText(lines.slice(index + 1))}
          {!last && "\n"}
        </span>
      );
    }
    const text = numbers
      ? lines.map((line) => line.number).join("\n")
      : logText(lines);
    return <span>{last ? text : text + "\n"}</span>;
  },
  (previous, next) =>
    previous.numbers === next.numbers &&
    previous.last === next.last &&
    previous.active === next.active &&
    previous.lines.length === next.lines.length &&
    previous.lines.every((line, i) => line === next.lines[i]),
);

export function Logs({
  config,
  transport,
  onBack,
}: {
  config: ConsoleConfig;
  transport: ConsoleTransport;
  onBack: () => void;
}) {
  const [lines, setLines] = useState<LogLine[]>([]);
  const [tail, setTail] = useState(config.tail ?? 1000);
  const [query, setQuery] = useState("");
  const [context, setContext] = useState(false);
  const [selected, setSelected] = useState<number>();
  const [follow, setFollow] = useState(true);
  const [frozen, setFrozen] = useState<{
    lines: LogLine[];
    lastNumber: number;
    dropped: number;
  } | null>(null);
  const [excerpt, setExcerpt] = useState<string | null>(null);
  const [wrap, setWrap] = useState(false);
  const [connection, setConnection] = useState<ConnectionState>("connecting");
  const [connectionMessage, setConnectionMessage] = useState("");
  const [session, setSession] = useState(0);
  const [feedback, setFeedback] = useState<string | null>(null);
  const buffer = useRef<LogLine[]>([]);
  const received = useRef(0);
  const frame = useRef<number | null>(null);
  const viewport = useRef<HTMLDivElement>(null);
  const appId = config.appId || "";

  function clearLines() {
    if (frame.current !== null) cancelAnimationFrame(frame.current);
    frame.current = null;
    buffer.current = [];
    received.current = 0;
    setLines([]);
    setSelected(undefined);
    setFrozen(null);
    setExcerpt(null);
  }

  useEffect(() => {
    clearLines();
    setConnection("connecting");
    setConnectionMessage("");
    setFeedback(null);
    if (!appId || !config.namespace) {
      setConnection("error");
      setConnectionMessage(
        "An application and namespace are required to view driver logs.",
      );
      return;
    }
    let active = true;
    let failed = false;
    let established = false;
    let socket: WebSocket;
    function flush() {
      frame.current = null;
      if (!active) return;
      // Publish one immutable, chronological snapshot per frame. Once full,
      // the next write position in the ring is also the oldest line.
      const ring = buffer.current;
      const start =
        ring.length === MAX_LOG_LINES ? received.current % MAX_LOG_LINES : 0;
      setLines(
        start ? ring.slice(start).concat(ring.slice(0, start)) : ring.slice(),
      );
    }
    function opened() {
      if (active) {
        established = true;
        setConnection("live");
        setConnectionMessage("");
      }
    }
    function message(event: MessageEvent) {
      if (!active) return;
      const text =
        typeof event.data === "string" ? event.data : String(event.data);
      const additions = text.split(/\r?\n/);
      // A terminating newline ends the last line; it does not add a blank one.
      // Preserve actual empty lines and multiline payloads as literal text.
      if (text.endsWith("\n")) additions.pop();
      for (const line of additions) {
        const index = received.current % MAX_LOG_LINES;
        buffer.current[index] = { number: ++received.current, text: line };
      }
      if (frame.current === null) frame.current = requestAnimationFrame(flush);
    }
    function errored() {
      if (!active) return;
      failed = true;
      setConnection("error");
      setConnectionMessage(
        "The log connection failed. Check your connection and try reconnecting.",
      );
    }
    function closed(event: CloseEvent) {
      if (!active) return;
      if (event.code === 1008) {
        setConnection("error");
        setConnectionMessage(
          "Logs are unavailable for this application, or you do not have access.",
        );
      } else if (
        event.code === 1011 ||
        (event.code !== 1000 && event.code !== 1005)
      ) {
        setConnection("error");
        // A refused handshake (for example, an access check) never opens; do
        // not describe it as an interruption of a working stream.
        setConnectionMessage(
          established
            ? "The log stream was interrupted. Reconnect to try again."
            : "The log stream could not be opened. The logs may be unavailable, you may not have access, or the service may be unreachable.",
        );
      } else if (!failed) {
        setConnection("closed");
        setConnectionMessage(
          "The log stream has ended. Reconnect to load the latest available logs.",
        );
      }
      if (frame.current !== null) {
        cancelAnimationFrame(frame.current);
        flush();
      }
    }
    try {
      socket = transport.openLogs(
        config.namespace,
        appId,
        tail,
        config.driverUid,
      );
    } catch (failure) {
      setConnection("error");
      setConnectionMessage(errorMessage(failure));
      return;
    }
    socket.addEventListener("open", opened);
    socket.addEventListener("message", message);
    socket.addEventListener("error", errored);
    socket.addEventListener("close", closed);
    return () => {
      active = false;
      socket.removeEventListener("open", opened);
      socket.removeEventListener("message", message);
      socket.removeEventListener("error", errored);
      socket.removeEventListener("close", closed);
      if (frame.current !== null) cancelAnimationFrame(frame.current);
      frame.current = null;
      socket.close();
    };
  }, [appId, config.namespace, config.driverUid, tail, session, transport]);

  const lastNumber = lines.at(-1)?.number ?? 0;
  const dropped = lastNumber - lines.length;
  const readingLines = frozen?.lines ?? lines;
  const { visible, matches } = useMemo(
    () => searchLines(readingLines, query, context),
    [readingLines, query, context],
  );
  const position =
    selected === undefined
      ? -1
      : matches.findIndex((line) => line.number === selected);
  const active = matches[position];
  const { text, numbers } = useMemo(
    () => logColumns(visible, active),
    [visible, active],
  );

  function revealMatch() {
    const view = viewport.current;
    const mark = view?.querySelector("mark");
    if (!view || !mark) return;
    const target = mark.getBoundingClientRect();
    view.scrollTop +=
      target.top -
      view.getBoundingClientRect().top -
      Math.max(0, (view.clientHeight - target.height) / 2);
    view.scrollLeft = 0;
  }
  useLayoutEffect(() => {
    if (active) revealMatch();
  }, [active, context, wrap]);
  function jump(direction: 1 | -1) {
    if (!matches.length) return;
    const start = position === -1 && direction === -1 ? 0 : position;
    const target =
      matches[(start + direction + matches.length) % matches.length];
    if (!frozen) setFollow(false);
    if (target === active) revealMatch();
    else setSelected(target.number);
  }
  // A layout effect, so the viewport is at the end before any scroll event is
  // handled. A later effect lets the event of an earlier automatic scroll see
  // newer lines below it and mistake them for the reader scrolling up.
  useLayoutEffect(() => {
    if (follow && !frozen && viewport.current)
      viewport.current.scrollTop = viewport.current.scrollHeight;
  }, [visible, follow, frozen, wrap]);

  async function copyLogs() {
    try {
      await navigator.clipboard.writeText(logText(visible));
      setFeedback(
        `${visible.length.toLocaleString()} visible log lines copied.`,
      );
    } catch {
      setFeedback(
        "Copy is unavailable in this browser. You can download the logs instead.",
      );
    }
  }

  function downloadLogs() {
    downloadText(
      logText(lines),
      `${appId.replace(/[^a-zA-Z0-9_.-]/g, "_") || "application"}.log`,
    );
  }

  const choices = [...new Set([100, 1000, 5000, MAX_LOG_LINES, -1, tail])];
  const appsLink = consolePath(
    config.basePath,
    `/webserver/apps?namespace=${encodeURIComponent(config.namespace)}`,
  );
  return (
    <>
      {config.embedded ? (
        <button className="back-link" onClick={onBack}>
          <Icon name="back" />
          Applications
        </button>
      ) : (
        <a className="back-link" href={appsLink}>
          <Icon name="back" />
          Applications
        </a>
      )}
      <header className="page-heading logs-heading">
        <div>
          <div className="eyebrow">DRIVER OUTPUT</div>
          <h1 tabIndex={-1}>
            Application logs<span className="heading-dot">.</span>
          </h1>
          <p className="log-identity">
            <span>{appId || "No application selected"}</span>
            <span className="identity-divider">/</span>
            <span>{config.namespace}</span>
          </p>
        </div>
        <span
          className={`connection-badge connection-${connection}`}
          role="status"
        >
          <span className="status-dot" />
          {connection === "live"
            ? "Live stream"
            : connection === "connecting"
              ? "Connecting"
              : connection === "closed"
                ? "Stream ended"
                : "Disconnected"}
        </span>
      </header>

      <div className="log-controls">
        <div className="log-controls-group">
          <label className="tail-control" htmlFor="console-tail">
            Initial lines
            <select
              id="console-tail"
              value={tail}
              onChange={(event) => setTail(Number(event.target.value))}
            >
              {choices.map((count) => (
                <option key={count} value={count}>
                  {count <= 0 ? "All available" : count.toLocaleString()}
                </option>
              ))}
            </select>
          </label>
          <button
            className={`button button-secondary ${follow ? "" : "button-active"}`}
            onClick={() => {
              if (!follow) setSelected(undefined);
              setFollow((value) => !value);
            }}
            aria-pressed={!follow}
          >
            <Icon name={follow ? "pause" : "play"} />
            {follow ? "Pause auto-scroll" : "Resume auto-scroll"}
          </button>
        </div>
        <div className="log-controls-group">
          <button
            className="button button-secondary"
            aria-pressed={!!frozen}
            onClick={() => {
              if (frozen && follow) setSelected(undefined);
              setFrozen(
                frozen
                  ? null
                  : {
                      lines,
                      lastNumber,
                      dropped,
                    },
              );
            }}
          >
            {frozen ? "Return to live output" : "Freeze reading view"}
          </button>
          <button
            className="button button-secondary"
            onClick={() => setSession((value) => value + 1)}
            disabled={connection === "connecting"}
          >
            <Icon name="refresh" />
            Reconnect
          </button>
          <button
            className="button button-secondary"
            onClick={() => void copyLogs()}
            disabled={!visible.length}
          >
            <Icon name="copy" />
            Copy visible
          </button>
          <button
            className="button button-secondary"
            onClick={downloadLogs}
            disabled={!lines.length}
          >
            <Icon name="download" />
            Download live buffer
          </button>
          <button
            className="button button-secondary"
            disabled={!visible.length}
            onClick={() => setExcerpt(logText(visible))}
          >
            Prepare excerpt
          </button>
        </div>
      </div>
      {frozen && (
        <p className="notice notice-info">
          Reading view frozen.{" "}
          {(lastNumber - frozen.lastNumber).toLocaleString()} new lines received
          · {(dropped - frozen.dropped).toLocaleString()} live-buffer lines
          discarded since freezing. Search and Copy visible use this snapshot.
        </p>
      )}
      {connectionMessage && (
        <div
          className={`notice ${connection === "error" ? "notice-warning" : "notice-info"}`}
          role={connection === "error" ? "alert" : "status"}
        >
          <Icon name={connection === "error" ? "alert" : "check"} />
          <span>{connectionMessage}</span>
        </div>
      )}
      {feedback && (
        <div className="notice notice-info" role="status">
          <span>{feedback}</span>
          <button
            className="icon-button"
            aria-label="Dismiss notification"
            onClick={() => setFeedback(null)}
          >
            <Icon name="close" />
          </button>
        </div>
      )}

      <section className="log-card" aria-label="Driver logs">
        <div className="log-toolbar">
          <div className="terminal-label">
            <Icon name="terminal" />
            <span>Driver logs</span>
            <span className="terminal-dot" />
          </div>
          <div className="log-search-controls">
            <label className="search-field log-search">
              <Icon name="search" />
              <span className="sr-only">Search logs</span>
              <input
                type="search"
                placeholder="Find in logs…"
                value={query}
                onChange={(event) => {
                  setSelected(undefined);
                  setQuery(event.target.value);
                }}
                onKeyDown={(event) => {
                  if (event.key === "Enter" && !event.nativeEvent.isComposing) {
                    event.preventDefault();
                    jump(event.shiftKey ? -1 : 1);
                  }
                }}
              />
            </label>
            <label className="wrap-control">
              <input
                type="checkbox"
                checked={wrap}
                onChange={(event) => setWrap(event.target.checked)}
              />
              Wrap lines
            </label>
            <button
              className="log-clear"
              onClick={clearLines}
              disabled={!lines.length}
            >
              Clear
            </button>
          </div>
        </div>
        {query && (
          <div className="log-matches">
            <label className="wrap-control">
              <input
                type="checkbox"
                checked={context}
                onChange={(event) => setContext(event.target.checked)}
              />
              Show 2 lines before and after
            </label>
            <div className="log-match-controls">
              <span>
                {active
                  ? `${position + 1} of ${matches.length} · Line ${active.number}`
                  : `${matches.length} matching ${matches.length === 1 ? "line" : "lines"}`}
              </span>
              <span className="sr-only" aria-live="polite">
                {active && `Selected log line ${active.number}`}
              </span>
              <button
                aria-label="Previous match"
                title="Previous match (Shift + Enter)"
                disabled={!matches.length}
                onClick={() => jump(-1)}
              >
                <Icon name="back" />
              </button>
              <button
                aria-label="Next match"
                title="Next match (Enter)"
                disabled={!matches.length}
                onClick={() => jump(1)}
              >
                <Icon name="arrow" />
              </button>
            </div>
          </div>
        )}
        <div
          ref={viewport}
          className={`log-viewport ${wrap ? "log-wrap" : ""}`}
          tabIndex={0}
          aria-label="Log output"
          onScroll={() => {
            const element = viewport.current;
            if (
              element &&
              follow &&
              !frozen &&
              element.scrollHeight - element.scrollTop - element.clientHeight >
                40
            )
              setFollow(false);
          }}
        >
          {visible.length ? (
            <div className="log-content">
              <pre className="log-numbers" aria-hidden="true">
                {numbers}
              </pre>
              <pre className="log-text" data-testid="log-text">
                {text}
              </pre>
            </div>
          ) : (
            <div className="log-empty">
              {query ? (
                <>
                  <Icon name="search" />
                  <strong>No matching log lines</strong>
                  <span>
                    {frozen
                      ? "Try another search in this frozen snapshot."
                      : "Try another search. New lines continue to arrive."}
                  </span>
                </>
              ) : (
                <>
                  <Icon name="terminal" />
                  <strong>
                    {connection === "connecting"
                      ? "Opening the log stream…"
                      : connection === "live"
                        ? "Waiting for log output"
                        : "No log lines to display"}
                  </strong>
                  <span>
                    {connection === "live"
                      ? "New lines will appear here as the driver writes them."
                      : "Use Reconnect to request available driver logs."}
                  </span>
                </>
              )}
            </div>
          )}
        </div>
        <div className="log-footer">
          <span>
            {query
              ? `${matches.length.toLocaleString()} matching`
              : `${visible.length.toLocaleString()} visible`}
            {query &&
              context &&
              ` + ${(visible.length - matches.length).toLocaleString()} context`}{" "}
            / {readingLines.length.toLocaleString()}{" "}
            {frozen ? "snapshot" : "buffered"} lines
            {dropped > 0
              ? ` · ${dropped.toLocaleString()} older lines discarded`
              : ""}
          </span>
          <span>
            {frozen
              ? "Reading view frozen"
              : follow
                ? "Following output"
                : "Auto-scroll paused"}{" "}
            · Buffer limit {MAX_LOG_LINES.toLocaleString()}
          </span>
        </div>
      </section>
      <p className="log-help">
        Press Enter or Shift + Enter in search to jump to the next or previous
        matching line. Copy visible and Prepare excerpt include any surrounding
        lines shown in the reading view. Download live buffer includes all
        currently buffered lines, including lines hidden by search, and uses the
        application ID in its filename. Prepare excerpt lets you review and mask
        a bounded selection locally. Changing the tail limit, reconnecting or
        clearing starts a fresh buffer and ends a frozen reading view.
      </p>
      {excerpt !== null && (
        <LogExcerpt text={excerpt} onClose={() => setExcerpt(null)} />
      )}
    </>
  );
}
