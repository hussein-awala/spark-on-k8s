# Inspect driver and executor resources

In the standalone console, open a Kubernetes application's **Details**, then
choose **Resources and executors**. Choose **Refresh resources** for another
snapshot. Opening the application list or leaving this panel open does not poll
the metrics API. If a request stalls for 20 seconds, the panel stops waiting
and offers **Retry resources**.

## Find a failed executor

Search the inspected pods by name, role, node, phase or reason. For example,
enter `OOMKilled` to find memory kills, including previous container attempts.
Each card shows pod phase, node, restart count and available waiting or exit
reasons. Use [Diagnostics](diagnostics.md) to check scheduling and other events.
An exit code by itself cannot establish why a container failed.

The API checks the selected driver UID before reading executors in the same
namespace. It reads one page of up to 20 executor pods matching Spark's
application selector and includes only those with a Pod owner reference matching
the driver name and UID. **Partial snapshot** means listing failed, additional
pods exceeded the limit, or some identities could not be verified. Deleted pods
cannot be recovered from this view. Refresh the application list if the driver
has been replaced.

## Find outliers

Use **Pod filter** to narrow the search. Counts cover the full snapshot.
The search box and selected filter both apply to the cards. Filtering and
sorting require no extra reads and leave the request and cost estimates unchanged.

- **Memory ≥ 90% of limit** and **CPU over request** match when any measured
  container meets the threshold. Only positive limits and requests qualify.
- **Memory kills** includes previous attempts. **Restarted** requires a
  positive restart count. Use **Failed** for the current pod phase.
- **Awaiting a node** shows pending pods with no assigned node. Check
  Diagnostics to see whether scheduling is blocked.
- **Missing usage** shows running pods with a missing CPU or memory sample
  for at least one regular container. A measured zero counts as available.

Use **Sort pods** to put the highest values first. Memory pressure compares
each measured container with its own positive memory limit and shows the
highest percentage and container name per pod. CPU usage sums cores across
regular containers, including sidecars. A missing CPU sample makes the pod
total unavailable. Restarts use the reported count, including init containers.
Unavailable values follow measured zeros. Ties keep their snapshot order.

## Compare usage with requests

Cards show CPU in cores and memory in MiB for each regular container, including
sidecars. The bars compare usage with requests. For example, 1.5 cores used
against a 1-core request displays 150%. The separate limit shows the configured
ceiling. A dash means the value was unavailable. A measured zero appears as 0.

Each sample has its own timestamp and window. The panel flags CPU below 25% or
above 100% of a positive request, and memory at or above 90% of a positive limit.
Use these observations to decide what to investigate.

- For low CPU, compare busy stages with idle periods and inspect task skew or
  limited parallelism before reducing cores.
- For high CPU, check sustained demand, runtime and throttling before raising
  requests.
- For high memory or a kill, check which container was affected. For Spark
  containers, compare peak memory, JVM heap and memory overhead with the limit.

Repeat the comparison across representative workloads. The panel never changes
resource settings.

## Estimate requested capacity over time

For each regular container, the console multiplies the current request by hours
since the current attempt started, stopping at its finish time for terminated
containers. A container requesting two cores and 4 GiB for 30 minutes contributes
one CPU core-hour and two GiB-hours. Parentheses show how many inspected
containers contributed to each subtotal. A search filters the cards only.

The estimate excludes unknown requests or durations, earlier attempts, deleted
pods, init containers and pending time before start. It assumes requests stayed
constant. Node overheads and idle cluster costs are excluded.

Open **Estimate cost** and enter your rates per CPU core-hour and GiB-hour.
Use one currency or accounting unit for both. With the example above, a CPU
rate of `0.04` and a memory rate of `0.005` give an estimate of
`1 × 0.04 + 2 × 0.005 = 0.05` in your chosen unit. This is a request-based
estimate. Your provider's pricing and actual invoice may differ.

Both rates start blank. Enter `0` for a free resource or leave a rate blank to
exclude that resource. A partial estimate reflects missing rates, incomplete
pod coverage, restarts or unavailable request-hours. No subtotal appears if
none of the priced resources has known request-hours. Rates stay in browser
memory only and clear when you refresh resources or close the panel.

## Access and missing samples

The console uses the API's configured namespace scope and namespaced core pod
`get` and `list` permissions. Usage is optional. It requires an available
`metrics.k8s.io/v1beta1` API and permission to `get` its `pods` in the same
namespace. This view grants no permissions. Requests, limits and failure reasons
remain available without metrics.

The API allows five seconds each for driver and executor reads. It requests
metrics only for inspected running pods, with up to four concurrent reads and
a shared four-second metrics deadline. A sample must match the namespace,
pod name, container name and any UID supplied by the metrics server. Some
servers omit the UID. The entire sample window must start after the current
container attempt began and end by the start of the snapshot. Samples ending
more than two minutes earlier or spanning more than two minutes are ignored.
A recently started or restarted container may need another sampling interval.
Clock skew, unavailable metrics or denied reads can also leave usage blank.
