# Live application updates

The standalone **Applications** page polls Kubernetes by default. For quicker
driver status updates, enable a short Kubernetes watch. Each visible tab can then
apply changes without fetching every loaded page at each refresh interval.

## Enable the watch

- For Helm, set `watch.enabled=true`. With external RBAC, grant the API service
  account `watch` on core `pods` in each served namespace alongside its existing
  list permissions. See [chart permissions](chart-deployments.md#review-the-chart-managed-permissions).
- For a standalone API process, grant the same permission to its Kubernetes
  identity and set `SPARK_ON_K8S_API_WATCH_ENABLED=true` before starting the API.
- Allow the reverse proxy to stream `text/event-stream` without buffering or
  caching. Use the same origin, path prefix and authentication as the console.
  Keep bearer credentials at the gateway. Native browser `EventSource` cannot
  set a custom authorization header.
- Choose a nonzero **Auto-refresh** interval. **Off** stops both live updates
  and periodic polling. Manual **Refresh** still works.

To verify the setup, open the browser's network panel and refresh a small
namespace. The `/webserver/api/apps` response should include a
`resource_version` and no next cursor. A request to
`/webserver/api/apps/watch` should stay open and carry driver changes. The
request includes the selected namespace and the opaque list version.

## What changes on screen

The console applies additions, changes and removals in small batches to an
in-memory snapshot for this tab. The API watches only pods matching
`spark-role=driver` and returns the same display fields as the list. A removed
driver can still have an archived entry. Disappearance alone says nothing
about job success.

The console pauses visible changes while a dialog is open. If the watch
changes or expires during confirmation, cancel and refresh the application
snapshot before trying again. Hidden tabs close their streams and refresh on
return. The Airflow task view and Spark History Server use their existing
refresh behavior.

## When polling takes over

- Partial pages keep polling. After loading more, a refresh starting on the
  first page can start a watch once the entire list has one consistent version
  and unambiguous driver identities.
- Each stream lasts about a minute. A normal end or expired Kubernetes version
  triggers a fresh list. If the stream stalls, the browser closes it after
  70 seconds.
- A failed stream, an early disconnect or inconsistent driver identities cause
  a fresh list and a minute of polling before a retry. The selected refresh
  interval controls polling. An unsupported browser continues polling.
- Each API worker admits up to 32 simultaneous watches. Additional tabs can
  keep polling. If streams close immediately, check the API account's
  namespace permissions and proxy buffering.
