# Spark Connect companion

Use an existing Spark Connect endpoint from notebooks or Python tools without
creating a Kubernetes job for every interactive query. This companion creates
independent client sessions. To create a server using the SDK or CLI, see
[Create a Spark Connect server on Kubernetes](spark_connect_server.md). For an
end-to-end notebook that provisions a server, runs distributed queries and resumes
after a kernel restart, follow [Jupyter notebooks on Kubernetes](jupyter.md).

Install the optional thin client in a Python 3.11–3.14 environment:

```bash
uv pip install 'spark-on-k8s[connect]'
```

The extra targets Spark 4 clients and keeps pandas below 3, as required for full
upstream compatibility. pandas 2 has no Python 3.15 wheels, so this optional extra
is limited to Python 3.11–3.14; the base SDK and CLI retain Python 3.15 support. For Spark 3.5 servers, install the base package
and a matching `pyspark[connect]` version instead. Match client and server versions
when possible. The base Spark-on-K8s CLI/SDK does not import PySpark or need Java.
The Spark 4 thin client also needs no local JVM.

## Named connection profiles

Create `connect.toml` with endpoint addresses and references to credentials:

```toml
[profiles.production]
endpoint = "sc://spark.example.com:443"
tls = true
token_env = "SPARK_CONNECT_TOKEN"

[profiles.local]
endpoint = "sc://127.0.0.1:15002"
tls = false
```

Set the referenced token through your normal secret manager or shell environment.
Profile files reject embedded credentials, connection-string parameters, duplicate
keys, and unknown settings. TLS is enabled by default. Non-loopback plaintext
connections require an explicit `allow_insecure = true`; use this only with a trusted
network or an independently protected tunnel. TLS verifies server certificates using
the upstream gRPC client. There is no disable-certificate-verification option.

Spark Connect clients always use TLS when a token is configured, except for the
hostname `localhost`, where Spark 4 clients send the token over gRPC local
credentials. A profile with `token_env` and `tls = false` is therefore rejected
unless its endpoint host is exactly `localhost`; use `sc://localhost:PORT` rather
than `127.0.0.1` for a tunneled token-protected server. PySpark also reads
`SPARK_CONNECT_AUTHENTICATE_TOKEN` from the environment, so unset it when using a
plaintext profile without a token.

```bash
spark-on-k8s connect check connect.toml --profile production --timeout 15 --output json
```

The check runs a small remote DataFrame action and reports the server's Spark
version and the PySpark client version that ran the query. It runs in a separate
process with a total timeout, so an unavailable server
cannot leave a stuck CLI. Exit codes are 0 for success, 1 for configuration/connection
failure, 2 for CLI usage errors, 5 for timeout and 130 for interruption. Error output
omits gRPC details that could contain credentials. A timed-out session may remain until
the server's session expiry policy cleans it up; the check never stops the shared server.

With `--output json`, the command writes one document using the
[automation contract](automation.md). `namespace` is empty because the check does not
use Kubernetes. A failure has `status: "error"`, `spark_version: null`,
`client_version: null`, `warnings: []` and `error: {code, message}` with
`operation_error`, `timeout` or `interrupted`:

```json
{
  "schema_version": 1,
  "operation": "connect_check",
  "namespace": "",
  "error": null,
  "status": "ok",
  "spark_version": "4.3.0",
  "client_version": "4.3.0",
  "warnings": []
}
```

### Check the application behind a tunnel

A port forward can reconnect to a different driver. If you have a
[Connect server receipt](spark_connect_server.md), use its `server.run.app_id`
to check the endpoint before running a query. These options are available in
the [current source](installation.md) and may be absent from older releases.

```bash
app_id=$(jq -er '.server.run.app_id' connect-server.json)
spark-on-k8s connect check connect.toml --profile local --expected-app-id "$app_id" --output json
```

The check reads `spark.app.id` before the test query. A match adds `app_id` to
the successful JSON result. A mismatch or unreadable ID fails the check with
exit code 1. The usual timeout still applies. Without the option, the command
skips the ID lookup and leaves the result unchanged.

The tunnel can change after the probe. In a notebook, use the saved CLI
receipt to check again when opening your own session.

```python
import json
from pathlib import Path

from spark_on_k8s.connect import ConnectProfile
from spark_on_k8s.connect_server import ConnectServerHandle

receipt = json.loads(Path("connect-server.json").read_text())
server = ConnectServerHandle.from_dict(receipt["server"])
profile = ConnectProfile.from_file("connect.toml", profile="local")
with profile.session(expected_app_id=server.run.app_id) as spark:
    spark.range(5).show()
```

The session reads the ID once at entry. If verification fails, it attempts to
release the session and raises `ConnectError` before your code runs. This check
uses the client's normal RPC timing. For a bounded preflight use
`profile.probe(timeout=15, expected_app_id=server.run.app_id)`. The ID is
reported by the server, so keep using your normal transport authentication.

### Client and server versions

A Spark Connect client of a different release can pass a tiny query and then fail
later with errors unrelated to your code. For example, the
[Jupyter guide](jupyter.md#start-an-isolated-jupyter-kernel) records a 4.3.0 client
that passed readiness against a 4.0.5 server and then failed to create a DataFrame
from local rows. When the check knows both versions and their major or minor
numbers differ (for example a 4.3 client with a 4.0 or 3.5 server), it adds a
`version_skew` warning. Patch releases such as 4.0.5 and 4.0.6 are not compared.

The warning does not change the result: the check still succeeds with exit code 0.
Text output prints it on stderr; JSON output lists it in `warnings` as
`{"code": "version_skew", "message": "..."}`. An unknown client version
(`client_version: null`) or an unparseable version produces no warning, which does
not establish compatibility. Install a client matching the server's major.minor
version. To make a script fail on any warning, check the field explicitly:

```bash
spark-on-k8s connect check connect.toml --profile production --output json > check.json
jq -e '.error == null and (.warnings | length) == 0' check.json
```

`ConnectProfile.probe()` returns the same `client_version` and `warnings`. In your
own sessions, compare the versions with `version_warnings()`:

```python
from pyspark.version import __version__ as client_version
from spark_on_k8s.connect import ConnectProfile, version_warnings

with ConnectProfile.from_file("connect.toml", profile="production").session() as spark:
    for warning in version_warnings(client_version, spark.version):
        print(warning["message"])
```

## Notebook and application sessions

Use the `connect` extra and the `production` profile above, pointed at your
existing Spark Connect endpoint. In the first notebook cell, load the profile
and define a query that creates a temporary view. This cell opens no session.

```python
from spark_on_k8s.connect import ConnectProfile

profile = ConnectProfile.from_file("connect.toml", profile="production")

def prepare_sample(spark):
    spark.range(5).createOrReplaceTempView("sample_ids")
    return spark.sql("SELECT count(*) AS n FROM sample_ids").first().n
```

In the second cell, run both queries in one session. The second query can see
the temporary view because it runs before the context closes. Collect the two
scalar values inside the block so later cells can use them after cleanup.

```python
with profile.session() as spark:
    count = prepare_sample(spark)
    total = spark.sql("SELECT sum(id) AS total FROM sample_ids").first().total

print(count, total)  # 5 10
```

Rerunning the second cell creates a fresh session and rebuilds the view.
Every context opens a separate Connect session and attempts to release it on exit,
even when user code raises an exception. If both application code and release fail,
the original application exception is preserved with a cleanup note. A release-only
failure raises `ConnectError`; server-side session expiry remains the fallback. It does not reuse or stop another notebook session.
After the generated-data example works, try your warehouse data (for example
`spark.read.parquet("s3a://warehouse/events/")`) only after verifying the server
has the required connector, storage permissions and data. Files and data paths
are interpreted on the server. Cluster-wide state and static
Spark configuration belong to the server; classic RDD/SparkContext APIs are not
available through Connect. Authenticate and authorize the server with your existing
gRPC gateway and identity system: profiles do not provide server-side isolation.

For local access to a private Kubernetes service, use your normal `kubectl port-forward`
tunnel and the loopback profile. The helper never reads or changes your kubeconfig.
`connection_string()` is available for advanced integration but can return credentials;
do not log it. Profile representations contain only the environment-variable name.

See the upstream [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
and [client installation guide](https://spark.apache.org/docs/latest/api/python/getting_started/install.html).
