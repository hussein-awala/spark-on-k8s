# Diagnose a Spark application

These commands are available from the current source tree. Check the documentation for your installed release before using them with a published package.

Diagnostics collect a bounded snapshot of driver and executor pod states and Kubernetes events. They explain observed image-pull failures, scheduling constraints, denied operations, OOM kills, crash loops, unavailable persistent volume claims and pods stopped by an elapsed [`max_runtime`](automation.md#limit-how-long-a-driver-can-run) (`deadline_exceeded`). Each finding contains a stable `code`, `severity`, affected resource, evidence and a suggested next step. An unsuccessful exit code alone is not treated as proof of an OOM kill or another specific cause.

## Inspect an application

Use the application ID returned by submission:

```shell
spark-on-k8s app diagnose --namespace spark --app-id YOUR_APPLICATION_ID
spark-on-k8s app diagnose --namespace spark --app-id YOUR_APPLICATION_ID --output json
```

The SDK accepts either an application ID or an exact driver pod name:

```python
from spark_on_k8s.client import SparkOnK8S

spark = SparkOnK8S()
report = spark.diagnose_app(namespace="spark", app_id="YOUR_APPLICATION_ID")
print(report.to_dict())

# Useful when the driver name was shortened with a hash or when inspecting an existing pod.
report = spark.diagnose_app(namespace="spark", pod_name="YOUR_DRIVER_POD")
```

The JSON report has `schema_version: 1`, `namespace`, `app_id`, `driver_pod`, `findings`, `inspected_pods`, `inspected_events`, `incomplete` and `collected_at`. A report with no findings means that no specific problem was observed. It does not establish that the application is healthy. Events and previous container termination states may describe earlier attempts that have since recovered.

If you saved a [Python run handle](automation.md#python-run-handles), use
`spark.diagnose_run(run)` to check the driver UID before collecting evidence.
A replacement Pod with the same name raises `ValueError`.

Collection reads at most 20 executors and 100 events per inspected pod by default. `--pod-limit` (1–50) and `--event-limit` (1–200) adjust those limits; the SDK accepts the same parameters and a positive `timeout` of at most 30 seconds (10 by default). Collection uses one executor page and one event page per inspected pod, without following pagination. A limit, denied read or timeout produces an incomplete report while retaining available evidence. A failed initial driver lookup produces an error.

Executor selection stays within the chosen namespace, uses Spark's application label, and verifies each executor's owner UID against the driver. Events must match the inspected pod UID, so events for a replaced pod with the same name are excluded. No logs, environment values, Secret contents or PVC contents are fetched. Event messages can still contain workload-specific information; share reports with the same care as Kubernetes events.

## Read a partial report

In this example, Kubernetes allowed the driver read but denied the event list.
The driver status still shows an image pull failure. This is the output of
`app diagnose --output json` for a synthetic driver, also available under
`diagnosis` in the [saved run result](automation.md#observe-a-saved-run).

```json
{
  "namespace": "spark",
  "app_id": "report",
  "driver_pod": "report-driver",
  "findings": [
    {
      "code": "collection_incomplete",
      "severity": "warning",
      "resource": "report-driver",
      "summary": "Some diagnostic evidence is unavailable",
      "evidence": "Event listing failed (403).",
      "remediation": "Inspect the active identity's namespace-scoped read permissions for this resource. Retrying unchanged credentials will not restore access.",
      "container": null
    },
    {
      "code": "image_pull_failed",
      "severity": "error",
      "resource": "report-driver",
      "summary": "Container image is unavailable",
      "evidence": "ImagePullBackOff",
      "remediation": "Check the image reference, registry reachability and imagePullSecrets in this namespace.",
      "container": "driver"
    }
  ],
  "inspected_pods": 1,
  "inspected_events": 0,
  "incomplete": true,
  "schema_version": 1,
  "collected_at": "2026-01-15T10:00:00+00:00"
}
```

Check the image reference on the live driver first. Use the same
cluster context to read the container names and images.

```bash
kubectl -n spark get pod report-driver -o jsonpath='{range .spec.containers[*]}{.name}{" "}{.image}{"\n"}{end}'
```

Here, `inspected_events: 0` means the collector could not read events.
The report cannot distinguish a bad image tag from missing registry access.
Ask the namespace owner to check event access for the collecting identity.
Even an empty findings list cannot rule out problems outside the snapshot.

## Console and Airflow task tab

Open application **Details** in the standalone console to see the same findings. The JSON endpoint is:

```text
GET /webserver/api/apps/{namespace}/pods/{driver_pod}/diagnostics
```

It returns `{ "application": { ... }, "diagnosis": { ... } }`. The two objects come from the same inspected driver pod. Query parameters `pod_limit` and `event_limit` use the bounds above. The endpoint permits up to five seconds for the initial driver lookup, followed by the bounded collection budget.

The optional [Airflow task tab](airflow.md) uses the shared diagnostics panel. Its backend resolves the task's application and checks the driver ownership annotation against the authorized task before returning findings. It does not accept a browser-supplied namespace or application ID. Diagnostics are unavailable after the driver is deleted; the task's history link remains separate. When an application does not succeed, the Airflow operators also write these findings and the driver's last log lines to the task log before cleanup; see the [failure postmortem](airflow.md#failure-postmortem). When the Spark API enables remote bearer authentication, the Airflow service URL must use a trusted gateway that authenticates the Airflow backend and injects that credential, or a separate restricted internal API. See [remote submission deployment](remote-submission.md#configure-the-server).

The API caller needs namespaced pod reads and `list` access to core `events`. Current source chart namespace Roles include this event permission. For an existing installation using an older chart or a custom service account, an administrator must review and add the permission before event collection can succeed. The page can still show pod evidence when event access is denied. API authentication and task authorization continue to apply; diagnostics do not grant additional access.

### Review a large snapshot

For more than 25 findings, use the severity filter and page controls to
inspect a smaller set. Filtering and paging use the loaded snapshot. The
redacted preview and download always count every finding in that snapshot.
After 20 seconds without a response the panel offers a retry. If an earlier
snapshot is still visible, check its age before acting on it.

### Share a redacted diagnostic report

In the standalone console or Airflow task tab, open **Details**, then choose
**Preview redacted report** under **Diagnostics**. Review the JSON and choose
**Download redacted report** to save `spark-diagnostics-redacted.json`.
The browser uses the displayed snapshot, even if the latest refresh failed.
Refreshing diagnostics closes the preview.

The file includes the incomplete flag, inspected pod and event counts and
finding counts grouped by code and severity. Unrecognized codes and severities
appear as `unknown`. It omits application and resource identifiers, event text,
summaries and remediation. Review the remaining counts and failure categories
before sharing.

### Share an incident report with an agent

In the current source tree, open the run link from a saved receipt or select
**Details** for a live driver. In **Diagnostics**, choose **Preview incident
report**. Review the categories and counts, optionally select **Omit capture
time**, then choose **Download incident report** to save `spark-incident.json`.
Both previews use the same snapshot. No second Kubernetes read or automatic
upload takes place.

The experimental [run inspection format](run-inspection.md) adds driver phase,
coverage gaps, container class, pod role, current or previous container state
and suggested checks. It excludes names, UIDs, event text and log lines.
For example, a previous executor failure can appear alongside a running driver.
Check output independently before retrying a job that may have written data.

The incident preview requires a successful snapshot matching the selected pod
UID. Refresh closes it, and a failed refresh leaves only the previous display
and legacy summary available. In Airflow the task binding also needs that UID.
The backend verifies the task annotation and rechecks the authorized binding
after collection. Older services or tasks without a recorded UID can still
show regular diagnostics. The tab reads a live driver and cannot retrieve
prior attempts after cleanup. See [saving incidents across retries](airflow.md#saving-incidents-across-retries).

### Read just the incident through the API

A trusted client can use the namespace, pod and UID from a previously verified
receipt or launcher record. Send exactly one UID header and keep these
coordinates inside the client. To omit the timestamp, use this request.

```http
GET /webserver/api/apps/{namespace}/pods/{driver_pod}/incident?omit_time=true HTTP/1.1
X-Spark-Driver-Uid: <observed-driver-uid>
```

A successful response contains only the incident JSON. Missing or malformed
UIDs return HTTP 400. A changed UID returns HTTP 409 before executor or event
collection. A missing driver returns HTTP 404. Treat errors as unavailable
evidence and keep error bodies out of the agent's input. The route uses the
same access controls and `pod_limit` and `event_limit` bounds as diagnostics.
The UID checks driver identity and grants no permissions. Restrict a gateway
to the intended reads if the client must have read-only access.

The console sends the same UID header to `/diagnostics` to request an
additional `incident` field. That **full response contains identifying
details**. Share only the reviewed download. Requests without the header
retain the original two-field response.

### Export a summary from the CLI or Python

Use `--output redacted-json` with a saved receipt to check the original
driver UID, or with an application ID when you have no receipt.

```bash
spark-on-k8s run diagnose run.json --output redacted-json > summary.json
spark-on-k8s app diagnose -n spark --app-id report --output redacted-json > app-summary.json
```

Only share stdout after checking the command succeeded and reviewing the
file. Keep stderr separate because it can contain operational details.
The result uses the same fields as the browser download. For the
[partial report](#read-a-partial-report), it contains two groups and
`incomplete: true`. The usual `--output json` still includes identifying details.

In Python, call `report.redacted_report()` on a `Diagnosis` to get the same
dictionary without another Kubernetes request. The original report retains
its full findings.

## Check cluster prerequisites

```shell
spark-on-k8s doctor --namespace spark --service-account spark
spark-on-k8s doctor --namespace spark --service-account spark --output json
```

`doctor` reads the named service account and submits non-persistent Kubernetes `SelfSubjectAccessReview` requests for the authenticated **caller's** application-management permissions. It does not impersonate the driver or apply resources. Service-account existence and the caller's access do not prove that the driver can create executors: `driver_permissions_verified` remains `false`. A denied or unavailable review is reported explicitly.

The caller checks cover pod creation, lookup, listing and deletion; driver log reads; service and ConfigMap creation; and event listing. They are targeted prerequisites, not an exhaustive validation of every optional workload feature. Cluster network reachability from the driver, image contents, admission policies and storage availability still require runtime evidence.

To prepare a namespace-scoped baseline driver role for administrator review, render manifests offline:

```shell
spark-on-k8s doctor --namespace spark --service-account spark --emit-rbac > driver-rbac.yaml
```

This command prints a Role and RoleBinding and never contacts Kubernetes. It does not create the namespace or service account and does not apply the manifests. The binding references the existing service account. The role allows Spark to manage pods, services and ConfigMaps within that namespace; collection deletion is limited to services and ConfigMaps for Spark cleanup. It grants no cluster-wide permissions, Secret access or pod exec access. Optional features such as dynamically created PVCs may need additional permissions that an administrator should review separately.

See the upstream [Spark Kubernetes service-account guidance](https://spark.apache.org/docs/latest/running-on-kubernetes.html#rbac) and [Kubernetes RBAC guidance](https://kubernetes.io/docs/concepts/security/rbac-good-practices/) when adapting the baseline to your workload.
