# Exercise the replicated gateway

Use this check before rolling out the [standalone chart](chart/README.md).
It runs the packaged gateway image, the chart's migration Job, two controller
Pods, two TLS server Pods, PostgreSQL and a real Spark driver and executor.
The script creates a fresh kind cluster with one control plane, one worker
and its own kubeconfig. The test uses small gateway CPU requests for local runs.
It accepts no existing cluster or external credentials.

## Run locally

Use a disposable Linux Docker engine with at least two CPUs, 8 GiB of RAM
and room for the Spark, gateway, PostgreSQL and node images. Install Python
3.11+, Docker with `docker image save --platform`, kind, kubectl, Helm and
OpenSSL with `req -addext`. Run from the repository root.

```sh
results=$(mktemp -d)
python3 -I integrations/gateway/tests/kind_ha.py --artifacts "$results"
cat "$results/kind-ha.json"
```

The check uses pinned images, temporary Secrets and a short-lived test
certificate. The client Pod has no service account token. HTTPS and Spark
Connect both verify TLS for the ClusterIP Service DNS name. Only credential
propagation checks address the two Pod IPs individually, using the same TLS
server name.

1. Acquire one reservation with the profile capped at one driver. Run a Spark
   SQL aggregation and close the session.
2. Add a second token for the same principal, then remove the first. Verify
   overlap and revocation on both servers without a restart.
3. Scale both Deployments down to one replica. Verify that surviving Pods are
   originals, renew through the Service and run SQL using the replacement
   credential.
4. Restore both replicas per role and restart both Deployments. Check ready
   Service endpoints, verify replacement Pod UIDs and repeat the query.
5. Check the same driver UID and Spark application throughout, separate
   sessions and private temporary views. Release, wait for idle verification,
   drain and verify zero active registry counts and empty compute Pods,
   Services and EndpointSlices.

The script attempts to delete its generated cluster and image tags on failure
as well as success. The result file is written only after successful cleanup.
Docker may cache pulled layers and build steps. A hard interruption can leave
the generated cluster behind. Verify the exact printed name before deleting
only that cluster using kind and a disposable kubeconfig.

## Deployment guardrails

Set at least two replicas of each role and check actual node and zone placement.
Disruption budgets limit voluntary evictions. Scaling is a separate operation
and can lower capacity below the budget. The chart rolls one extra Pod per role
with zero planned unavailability and a five-second readiness window. Reserve
capacity for those Pods and terminating replicas, including their database
connections. A controller needs time for an already claimed task to finish.

On termination, the TLS server fails readiness and new lease acquisition,
stops accepting new gRPC calls and gives existing RPCs up to 30 seconds.
Health, lease renewals and releases remain available for five seconds while
endpoints update. HTTP requests then have 15 seconds to finish. Both listeners
drain concurrently within the chart's 45-second termination window. Allow
long writes to finish before a planned rollout. Verify the outcome of an
interrupted write before submitting another statement.

For routine rotation, overlap tokens with identical grants, wait for every
replica to accept the replacement and move clients before revoking the old
token. Mounted Secret updates are asynchronous. A revoked credential can
interrupt an active stream. Certificates and database credentials still need
a rollout as described in the chart guide.

This check runs between SQL calls while a reservation remains active. It
does not measure continuity of in-flight SQL, database failover, node loss,
cross-zone behavior or NetworkPolicy enforcement. The test database is
ephemeral and private to this cluster. Production requires a durable single
writer with tested failover and a network plugin enforcing driver isolation.
