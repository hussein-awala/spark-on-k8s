# Retry a gateway SQL check safely

The development adapter offers two bounded retry paths for a dbt gateway
profile using Spark Connect 4.3 or Foundry ADBC 0.5.0. Both are off by
default. Set `sql_retries` inside the existing [gateway mapping](../../docs/user-guide/dbt_gateway.md).

```yaml
method: connect
query_timeout: 60
gateway:
  endpoint: sc://gateway.example.org:15002
  api_url: https://gateway.example.org:8443
  credential_file: /run/identity/spark-token
  sql_retries: 2
```

Choose an integer from 0 to 3. Keep the top-level `query_retries` at zero.
Managed profiles and Thrift keep their existing behavior.

## Ordinary SQL

With retries enabled the adapter checks the current Spark session using
`GetStatus` before submitting a statement. If the gateway is temporarily
unavailable or busy, the adapter can retry this check without submitting SQL.
This adds one control RPC per statement on Connect. ADBC already performs
the check. The same driver, session IDs and live reservation are required
throughout. Failure of an identity check stops work.

A statement passed to dbt, including `run_query`, is submitted at most
once by the adapter. A read may invoke a function with side effects.
If a connection drops during a write, verify the destination before
retrying the model. A failed response may still represent a committed write.

## Retrying a metadata read

Use the following macro in a project and run it with
`spark-on-k8s-dbt run -- run-operation list_visible_tables` on a gateway target.

```jinja
{% macro list_visible_tables() %}
  {% if execute %}
    {% for row in adapter.gateway_read("tables") %}
      {{ log(row[1], info=true) }}
    {% endfor %}
  {% endif %}
{% endmacro %}
```

The method returns a list of tuples using Spark's column order. It accepts
only four names. The adapter generates the entire command from that name.

| Name | SQL |
|---|---|
| `catalogs` | `SHOW CATALOGS` |
| `databases` | `SHOW DATABASES` |
| `tables` | `SHOW TABLES` |
| `views` | `SHOW VIEWS` |

Enable this only where the catalog provides side-effect-free listing
operations. Results can change between attempts. For these fixed reads,
the adapter can resubmit on a structured transport status of `UNAVAILABLE` or
`RESOURCE_EXHAUSTED` before receiving a DataFrame or Arrow stream. Plain
SQL strings, even identical text, never opt into resubmission. SQL errors,
unclassified driver errors, cancellation, deadlines, and failures while
consuming results stop the attempt.

Preflight and resubmission share one retry count per statement, using
100, 200 and 400 ms delays. Each preflight gets at most five seconds.
A configured query timeout covers the whole statement, including retries.
Each retry must confirm the same session again. A new read can use a
new Spark operation ID. The gateway still decides whether the driver
is eligible for reuse after the run.
