# Spark Connect console

The standalone console can list drivers created by the
[Connect server helper](spark_connect_server.md), show when a runtime limit is
approaching and verify a server receipt before cleanup. It works without a
local PySpark installation.

## Enable the page

Set `SPARK_ON_K8S_API_CONNECT_ENABLED=true` on the API and restart it. The page
is off by default. Open **Spark Connect** in the sidebar or visit
`/webserver/connect?namespace=spark` under the API base path. The page uses
the API's [namespace scope](../security-boundaries.md#namespace-scope) and
Kubernetes credentials. Keep the console behind your normal access controls.
Enabling the page grants its viewers access to driver metadata in that scope.

The API service account needs the following permissions in the selected namespace.

| Operation | Kubernetes access |
| --- | --- |
| List labeled drivers | `list` on `pods` |
| Verify the receipt | `get` on `pods` and `services` |
| Read optional Spark 4.3 activity | Additional `get` on `pods/proxy` |
| Request deletion | Additional `delete` on `pods` and `services` |

The page requests up to 50 pods at a time. **Load more** continues the same
listing. **Refresh** starts a new listing and updates the driver phases. Labels
identify candidates. Only a matching receipt can verify ownership.

## Find a server

Search by part of a name or application ID, ignoring case. Combine the search
with a driver status or **15 min left or less**. The count on that button
includes all loaded drivers in the warning window, even when another filter
hides some of them. The **Servers** count shows how many match all filters.

Choose **Deadline first** to see the earliest estimated deadlines across
loaded pages. The warning window includes drivers that have reached their
estimated deadline. Drivers without a known deadline, terminated drivers and
those being deleted appear last when sorted and never enter the window.

Searching and sorting work locally. Use **Load more** to check the next page
even if nothing matches yet. **Refresh** keeps your filters and starts again
from the first page. Selecting a different namespace clears the filters.

## Read the runtime limit

Age starts at driver creation. Kubernetes measures the runtime limit from the
pod's start time, so scheduling delays can make the two differ. The page counts
down from the observed time remaining and highlights the last 15 minutes.
**Deadline reached** is an estimate. Refresh to see whether Kubernetes stopped
the driver. A configured limit without a start time shows **Deadline unknown**.

The SDK's `list_connect_servers` and the CLI's JSON list also include
`max_runtime` and `remaining_seconds` in seconds. An unset limit gives two
`null` values. If the limit is known but the start time is missing, only
`remaining_seconds` is `null`.

## Verify a server and inspect activity

Choose **Inspect**, then select the version 1 JSON file saved by
`spark-on-k8s connect server create --receipt-file`. The console accepts
receipts up to 64 KiB. It checks the selected driver and namespace locally and
sends the receipt to the same API. Closing the dialog discards the selection.
Use the receipt file alone. Never provide a Spark profile, kubeconfig or token.

The API checks the recorded driver and both Service identities. It reports
missing resources and shows the private endpoint when all match. For running
servers, it also attempts to read [session and operation counts](spark_connect_server.md#monitor-activity-and-stop-a-quiet-server)
through the Kubernetes pod proxy. **Unknown** means activity could not be
verified. Even zero active sessions is a snapshot. Neither inspection nor
listing runs a Spark query. Use `connect server wait` for a readiness check.

Choose **Recheck receipt** to refresh the resource identities and activity
without selecting the file again. The dialog keeps the selected receipt in
memory only. A recheck clears the previous observation and any deletion
confirmation. If verification fails, recheck or select a different receipt.
Closing the dialog discards the receipt and stops a pending status request.

For a running or starting driver with both Services verified, **View this run**
opens the [read-only run page](getting_started.md#follow-one-run). The link
includes the namespace, application ID, driver pod name and UID. The page
checks the current driver again before offering logs and diagnostics.

## Delete a verified server

The page offers **Delete server** only when the driver is present and all
of these conditions hold.

- [Remote submission](remote-submission.md) is enabled and the API authenticated
  the operator bearer. Use a trusted gateway for the standalone browser session.
- The namespace belongs to both the API scope and the submission policy.
- `SPARK_ON_K8S_API_WEBSERVER_APPS_DELETE_BUTTON=true`.

Drain new connections first. Deleting the server interrupts active sessions.
Type the application ID to confirm. The API rechecks resource ownership and
requests deletion with UID preconditions. A same-name replacement fails the
identity check. The API [audits the request](operations.md#audit-events-and-metrics)
as `connect.delete`.

Deletion and garbage collection are asynchronous. If a request fails or times
out, some resources may already be gone. Keep the receipt and run
`spark-on-k8s connect server status connect-server.json` before any retry.
A server whose driver has disappeared drops out of the list. Use the
[receipt-based CLI cleanup](spark_connect_server.md) for remaining Services.
