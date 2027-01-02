# Install the experimental gateway

This standalone chart is opt-in. The SDK chart and managed dbt workflow do not install it.
It runs two TLS servers and one controller by default, backed by an external PostgreSQL
database. See the [gateway guide](../README.md) for client and operator workflows.

## Prepare a private deployment

Use dedicated gateway and compute namespaces for a single trusted group. The example
uses release `analytics`, gateway namespace `spark-gateway` and compute namespace `spark`.
Supply the compute namespace and its driver service account before installing. For new
namespaces, the following grants match the disposable Spark fixture.

```sh
kubectl create namespace spark-gateway
kubectl create namespace spark
kubectl -n spark create serviceaccount spark-driver
kubectl -n spark create role spark-driver \
  --resource=pods,services,configmaps --verb=get,list,watch,create,delete,patch,update
kubectl -n spark create rolebinding spark-driver \
  --role=spark-driver --serviceaccount=spark:spark-driver
```

The installer must also be able to create RBAC and NetworkPolicy in the compute namespace
and a ClusterRole and binding for the controller to read that namespace's UID.
By default only the controller gets a Kubernetes token. It creates and retires Pods and
Services, lists dependent ConfigMaps and EndpointSlices, and reads Spark activity via
`pods/proxy`. Executor tolerations also require creating, patching and deleting generated
ConfigMaps. Access to create Pods can indirectly grant access to mounted Secrets and
other service accounts in that namespace. Keep gateway credentials out of compute.

The optional [batch scheduler](../SCHEDULER.md) adds separate workers, an
identity Secret mount and a dedicated Kubernetes account with limited Pod and
Service privileges in a third namespace. It is disabled by default.

Use a network plugin that enforces ingress NetworkPolicy. Spark's private driver
connection is plaintext. The chart allows port 15002 only from this release's server
and controller Pods, and permits executor traffic on 7077 and 7078 in the compute
namespace. If your plugin filters control-plane traffic, set `spark.apiServerCIDRs` to
the narrow source ranges used by the API server's Pod proxy on 4040. Missing Spark UI
evidence prevents reuse. Check for other policies granting access, since their allows
are additive. Restrict Pod creation and labeling, host networking, port forwarding and
proxy access in both namespaces. Verify that an ordinary client Pod can reach the
gateway and cannot reach a driver directly. These safeguards assume trusted SQL users.

## Supply credentials and an image

Use PostgreSQL 14 or later and a dedicated schema. The migration owner needs
permission to create tables, indexes, functions and triggers. For the first
migration from exclusive drivers, follow the [upgrade procedure](../ISOLATION.md#upgrade)
before starting the Helm upgrade. A mixed deployment cannot enforce shared
membership or named holders.
Store its single-line PostgreSQL connection string in a protected file named `database`.
Use a verified TLS connection to PostgreSQL. Prepare `identities.json` as described in
the [gateway guide](../README.md). Each identity needs a unique token and a future
expiry with a time zone. Workload identities select one profile, such as `analytics`.
Operators use `"operator": true` without a profile.

Issue a certificate covering `gw-analytics.spark-gateway.svc` and any other hostname
clients use. Supply the certificate chain and matching private key in PEM format.
Distribute the trusted CA to clients. Use existing Secrets or create them from files
outside the checkout. Never put credentials into Helm values, including Spark settings.

```sh
kubectl -n spark-gateway create secret generic gateway-credentials \
  --from-file=database --from-file=identities.json
kubectl -n spark-gateway create secret tls gateway-tls --cert=tls.crt --key=tls.key
```

Build the [gateway image](../Dockerfile) from the `integrations/gateway` directory,
publish it to your private registry and set `GATEWAY_IMAGE` to its full digest reference.
The default image is a placeholder. From the repository root, render and install with
the same reviewed values.

```sh
chart=integrations/gateway/chart
helm lint --strict "$chart" --set-string image="${GATEWAY_IMAGE:?}"
helm template analytics "$chart" -n spark-gateway --set-string image="$GATEWAY_IMAGE"
helm upgrade --install analytics "$chart" -n spark-gateway \
  --set-string image="$GATEWAY_IMAGE" --wait --wait-for-jobs --timeout 10m
kubectl -n spark-gateway get deployments,jobs,services
```

The migration Job runs on each Helm revision. Migrations are idempotent and serialized
in PostgreSQL. Deployments run `check` before starting and retry until the registry
is available. A ClusterIP Service exposes HTTPS on 8443, including `/healthz` and
`/readyz`, and Spark Connect over TLS on 15002. No driver URL is required on clients.

## Size and maintain replicas

The one-controller default can pause startup and retirement while Kubernetes
replaces that Pod. For redundancy set both `serve.replicas` and
`controller.replicas` to at least two. The scheduler prefers separate nodes and
zones for each role. Check the actual placements. At two or more replicas per
role a PodDisruptionBudget allows one voluntary disruption for that role.
This cannot protect a single Spark driver, recover a dropped SQL stream or
supply PostgreSQL failover. Configure an independent, single-writer database
service and test failover before relying on it.

Plan server count for peak simultaneous streams and measured memory per
stream. A long-lived gRPC channel can concentrate many calls on one Pod.
Test the actual client distribution and allow space for a server to drain.
Controllers claim work concurrently from PostgreSQL. Allow at least one free
worker for retirement and account for startup latency when sizing a burst.
A rollout can temporarily add a Pod per Deployment. Include surge Pods when
budgeting database connections. Reduce admission before scaling down.

## Operate and remove

Review [values.yaml](values.yaml) for capacity and expiry settings. The example pins
Spark 4.3.0. Configure a durable catalog and warehouse before running jobs that need to
share tables across drivers. Pass public Spark settings under
`profiles.analytics.compute.spark_conf`. Bump the profile revision when changing
compute and keep `max_runtime` above startup plus idle time plus the larger of the lease and minimum remaining lifetime.
The chart assigns a common `spark.namespace`, `spark.serviceAccount` and fixed ports.
Changes to the generated configuration roll both Deployments. The server rereads
identities after Kubernetes updates the mounted Secret. Roll the server after changing
the certificate and both Deployments after changing the database credential.

Before incompatible changes or uninstalling, stop new clients and drain drivers through
the operator API. Allow active runs to finish. Check the registry and compute namespace
for remaining drivers, Services and dependents. Resolve any quarantined resources while
the controller and ingress policy are available. Then run
`helm uninstall analytics -n spark-gateway`. The external database, credentials,
namespaces and driver service account remain under operator control.
