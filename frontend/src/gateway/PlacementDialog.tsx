import { useEffect, useState } from "react";
import { Dialog } from "../Dialog";
import { AccessDenied, placement, type Placement } from "./client";

function Details({ data }: { data: Placement }) {
  const slots = data.members.reduce((total, m) => total + m.slots, 0);
  return (
    <>
      <p>
        <strong>
          {data.profile} · {data.revision}
        </strong>
        <br />
        {data.isolation} isolation{data.team && " · " + data.team} ·{" "}
        {data.state}
        {data.draining && " · draining"}
      </p>
      {!data.current_policy && (
        <p className="notice">
          This generation differs from the current policy or the profile was
          removed.
        </p>
      )}
      <dl>
        <dt>Reserved slots</dt>
        <dd>
          {slots} / {data.slot_limit ?? "unknown"}
        </dd>
        <dt>Minimum runtime left at grant</dt>
        <dd>
          {data.grant_floor === null ? "Unknown" : data.grant_floor + " s"}
        </dd>
        <dt>Runtime deadline</dt>
        <dd>
          {data.runtime_until
            ? new Date(data.runtime_until).toLocaleString()
            : "No deadline recorded"}
        </dd>
        <dt>Named session detach window</dt>
        <dd>
          {data.named_detach_seconds === null
            ? "Unknown"
            : data.named_detach_seconds
              ? data.named_detach_seconds + " s"
              : "Disabled"}
        </dd>
      </dl>
      <h3>Lease members ({data.members.length})</h3>
      <small>Reopen to refresh. Expired members remain until cleanup.</small>
      {data.members.map((member) => (
        <div key={member.lease_id} className="gw-member">
          <strong>{member.principal}</strong> · {member.slots}{" "}
          {member.slots === 1 ? "slot" : "slots"}
          <br />
          {member.kind} · {member.state}
          {member.attachment && " · " + member.attachment}
          <br />
          <small>
            Lease expiry · {new Date(member.expires_at).toLocaleString()}
          </small>
          <br />
          <span className="mono">{member.lease_id}</span>
        </div>
      ))}
    </>
  );
}

export function PlacementDialog({
  token,
  id,
  onClose,
  onDenied,
}: {
  token: string;
  id: string;
  onClose: () => void;
  onDenied: (message: string) => void;
}) {
  const [data, setData] = useState<Placement>();
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    placement(token, id, controller.signal)
      .then((result) => {
        if (!controller.signal.aborted) setData(result);
      })
      .catch((reason) => {
        if (controller.signal.aborted) return;
        if (reason instanceof AccessDenied)
          onDenied("Access denied. Enter a valid operator token.");
        else setFailed(true);
      });
    return () => controller.abort();
  }, [id, token, onDenied]);
  return (
    <Dialog title="Driver placement" className="gw-placement" onClose={onClose}>
      <span className="mono">{id}</span>
      {data ? (
        <Details data={data} />
      ) : failed ? (
        <p role="alert">Placement unavailable. Close and reopen to retry.</p>
      ) : (
        <p role="status">Loading placement…</p>
      )}
    </Dialog>
  );
}
