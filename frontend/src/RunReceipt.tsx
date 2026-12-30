import { Icon } from "./icons";
import { downloadText } from "./LogExcerpt";
import type { RunIdentity } from "./types";

export function RunReceipt({ run }: { run: RunIdentity }) {
  const { namespace, app_id, driver_pod, driver_uid } = run;
  function download() {
    const receipt = {
      schema_version: 1,
      run: { namespace, app_id, driver_pod, driver_uid },
    };
    downloadText(JSON.stringify(receipt, null, 2) + "\n", `${app_id}.json`);
  }
  return (
    <button className="button button-secondary" onClick={download}>
      <Icon name="download" />
      Download receipt
    </button>
  );
}
