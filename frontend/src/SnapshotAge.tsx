import { useClock } from "./Duration";

export function SnapshotAge({
  fetchedAt,
  label,
}: {
  fetchedAt: Date | null;
  label: string;
}) {
  const now = useClock();
  if (!fetchedAt) return <span>{label}: no successful fetch yet.</span>;
  const seconds = Math.max(0, Math.floor((now - fetchedAt.getTime()) / 1000));
  return (
    <span>
      {label} fetched{" "}
      <time
        dateTime={fetchedAt.toISOString()}
        title={fetchedAt.toLocaleString()}
        aria-label={`${fetchedAt.toLocaleString()} (${seconds}s ago)`}
      >
        {seconds}s ago
      </time>
      .
    </span>
  );
}
