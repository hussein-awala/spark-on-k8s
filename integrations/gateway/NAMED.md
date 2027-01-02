# Resume a named Spark Connect session

Use a named session when a second process needs the first process's temporary
views or session configuration. Both processes must authenticate as the same
workload principal on the same compute profile and, for team profiles,
with the same team grant. Each team member owns their own names. Anyone sharing that principal
has the same permissions. Keep credentials separate across trust boundaries.

## Enable the feature

Run the gateway migration and replace all old edges, controllers and workers
before enabling this feature. Old gateways cannot enforce the holder check.
Set `named_detach_seconds` on a profile to a value from 1 to 3600, for example
180. The default of 0 disables the feature. Bump the profile revision and use
the same policy on all replicas. Keep the detach window below Spark's own
session inactivity timeout. The driver's hard runtime limit still applies.

A named reservation uses one ordinary session slot. Its driver consumes
capacity throughout the detach window, even if the driver idle window is
zero. Attached clients use `lease_seconds`. Spark calls refresh the lease,
including the existing heartbeat during long calls. Renew over HTTPS during
long periods with no calls. Detaching switches to a separate, fixed deadline
on PostgreSQL's clock. A detached session cannot be renewed.

PostgreSQL keeps the owner, name, generation, Spark client and server IDs,
holder digest, operation IDs and lifecycle metadata. SQL, authorization
tokens and raw holder IDs stay out of the registry. Session contents live
only on the original driver. Spark eviction, driver loss, an unconfirmed
handoff or expiry can destroy them. Use a catalog and durable storage for
data that must survive driver failure.

## Two Python processes

Install `pyspark-client==4.3.0` and `httpx`. Use a gateway certificate trusted
by both clients. Run this script as `python handoff.py create`, then run
`python handoff.py resume <id>` with its printed reservation ID before the
detach deadline. Leave `SPARK_CONNECT_RELEASE_SESSION_ON_EXIT` disabled.
Never log the connection URL or the attach response.

```python
import sys
import time
from pathlib import Path
from urllib.parse import quote
from uuid import uuid4

import httpx
from pyspark.sql.connect.session import SparkSession

host = "gw-analytics.spark-gateway.svc"
token = Path("/run/identity/spark-token").read_text().strip()
create = sys.argv[1] == "create"
with httpx.Client(
    base_url=f"https://{host}:8443",
    headers={"Authorization": f"Bearer {token}"},
    timeout=30,
) as api:
    if create:
        intent = {"name": "month-end", "request_id": str(uuid4())}
        lease = api.post("/v1/named", json=intent).raise_for_status().json()
        resource = "/v1/named/" + lease["id"]
        while lease["state"] == "starting":
            time.sleep(1)
            lease = api.get(resource).raise_for_status().json()
        if lease["state"] != "available":
            raise RuntimeError(lease["state"])
    else:
        resource = "/v1/named/" + str(sys.argv[2])

    bound = api.post(resource + "/attach").raise_for_status().json()
    url = (
        f"sc://{host}:15002/;use_ssl=true;token={quote(token, safe='')}"
        f";session_id={bound['session_id']};x-spark-reservation={bound['id']}"
        f";x-spark-holder={bound['holder_id']}"
    )
    with SparkSession.builder.remote(url).create() as spark:
        spark.release_session_on_close = False
        if create:
            spark.sql("CREATE TEMP VIEW checkpoint AS SELECT 42 AS answer")
        else:
            assert spark.sql("SELECT answer FROM checkpoint").first().answer == 42

    action = "/detach" if create else "/end"
    api.post(resource + action, json={"holder_id": bound["holder_id"]}).raise_for_status()
    print(bound["id"])
```

## Owner API and failure handling

Send one bearer credential over HTTPS. Operators have no session access.

| Endpoint | Contract |
| --- | --- |
| `POST /v1/named` | Send a name and a UUID request ID. Retry a lost reply using that same request ID. A name starts with an ASCII letter or digit and allows letters, digits, dot, underscore and hyphen up to 63 characters. |
| `GET /v1/named` | List up to 100 names belonging to this principal and profile, including lost names. Supply `?after=<next_after>` for another page. |
| `GET /v1/named/{id}` | Read registry state and expiry. This call does not check the live driver. |
| `POST /v1/named/{id}/attach` | No body. Claims a fresh holder UUID. The first call checks Spark's app ID and records the server session ID. Later calls require a successful GetStatus for that exact session. |
| `POST /v1/named/{id}/renew` | Send `{"holder_id":"<uuid>"}` while attached. |
| `POST /v1/named/{id}/detach` | Send the holder ID after all calls have finished. Invalidates that holder without releasing the Spark session. |
| `POST /v1/named/{id}/end` | Send the current holder ID to validate and release the Spark session. To free a terminal lost name, send `{"acknowledge_lost":true}`. A subsequent reservation needs a fresh request ID. |

An ordinary Spark `ReleaseSession` ends the reservation. Closing only the
local channel and explicitly detaching permits a handoff. HTTP 409 can
indicate an active holder, outstanding calls or a draining driver. A
previously detached peer can still reconnect to finish while draining,
but cannot detach again.

A long result can span several response streams. The holder can renew and
use `ReattachExecute` through any gateway replica. Detach returns HTTP 409
until Spark reports completion for **each** pending operation and all calls
have finished. Ending the session with a result still pending retires the
driver after its last reservation. These checks also apply when
`strict_handoff` is disabled. Drain previous gateway versions before the
migration. Older servers cannot enforce the pending-result check.

Check status before taking another action. Never detach after a failed or
ambiguous write. If a client crashes with an outstanding call, or the
attach reply is lost and the holder UUID is unknown, the lease expires.
There is no forced takeover. A lost session returns HTTP 410 on attach.
Investigate any uncertain writes before acknowledging loss. After a change
of isolation mode, the same principal, profile and team can still list and
acknowledge old names once the leases fail or expire. The gateway
does not rerun SQL, recreate a lost session or move its state to a fresh
driver.
