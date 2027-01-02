"""Run one built-in workload in an isolated client process with a private working directory."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from spark_on_k8s.connect import ConnectProfile
from spark_on_k8s.connect_server import ConnectServerHandle
from spark_on_k8s.workspace import _read_json, _request


def fixture(spark, snapshot):
    """Two immutable examples of the retrieval starter's staged coverage relation."""
    if snapshot not in ("last_closed", "reconciled"):
        raise ValueError("Unknown snapshot")
    # Same digest across tenants or access policies denotes different vector keys.
    rows = [
        ("A", "a", "staff-v1", "1", "keep", False),
        ("A", "b", "staff-v1", "2", "add", True),
        ("A", "e", "private-v1", "3", "add", True),
        ("A", "f", "staff-v1", "1", "add", False),
        ("A", "g", "staff-v1", "2", "add", True),
        ("B", "a", "staff-v1", "1", "add", True),
    ]
    if snapshot == "last_closed":
        rows += [
            ("A", "b", "staff-v1", "4", "remove", False),
            ("A", "c", "staff-v1", "5", "remove", False),
            ("A", "d", "staff-v1", "6", "remove", False),
            ("A", "e", "staff-v1", "3", "remove", False),
        ]
    else:
        rows = [(*row[:4], "keep", False) for row in rows]
    data = [
        (tenant, doc, policy, "m1", "c1", digest * 64, action, missing)
        for tenant, doc, policy, digest, action, missing in rows
    ]
    data.append((None, None, None, None, None, None, "exclude", False))
    return spark.createDataFrame(
        data,
        "tenant STRING, doc STRING, policy STRING, model STRING, chunker STRING, "
        "digest STRING, action STRING, missing BOOLEAN",
    )


def aggregate(coverage):
    from pyspark.sql import functions as F

    key = F.struct("tenant", "policy", "model", "chunker", "digest")
    action = F.col("action")
    eligible = action.isin("add", "keep")
    return (
        coverage.agg(
            F.count_if(action != "remove").alias("source_records"),
            F.count_if(eligible).alias("eligible_links"),
            F.countDistinct(F.when(eligible, key)).alias("eligible_keys"),
            F.count_if(action == "exclude").alias("excluded_records"),
            F.countDistinct(F.when(eligible & F.col("missing"), key)).alias("missing_keys"),
            F.count_if(action == "add").alias("links_to_add"),
            F.count_if(action == "remove").alias("links_to_remove"),
        )
        .first()
        .asDict()
    )


def evaluate(spark, request):
    """Build only the reviewed DataFrame operations over the fixed fixtures."""
    from pyspark.sql import functions as F

    request = _request(request)
    snapshot = request["snapshot_ref"]
    if request["check"] == "embedding_coverage":
        return aggregate(fixture(spark, snapshot))

    # Raw intake before staging. Document IDs are scoped to a tenant.
    rows = [("A", doc, 1) for doc in ("a", "b", "d", "e", "f", "g")] + [("B", "a", 1)]
    if snapshot == "last_closed":
        rows += [("A", "b", 2), ("A", "h", None)]
    intake = spark.createDataFrame(rows, "tenant STRING, doc STRING, revision INT")
    if request["check"] == "duplicate_ids":
        result = (
            intake.groupBy("tenant", "doc")
            .count()
            .agg(
                F.sum("count").alias("source_records"),
                F.count_if(F.col("count") > 1).alias("duplicate_ids"),
            )
        )
    else:
        missing = F.col("tenant").isNull() | F.col("doc").isNull() | F.col("revision").isNull()
        result = intake.agg(
            F.count("*").alias("source_records"), F.count_if(missing).alias("rows_with_nulls")
        )
    return result.first().asDict()


def _run_workload(compute):
    task = _read_json(sys.stdin, 2048)
    server = ConnectServerHandle.from_receipt("server.json")
    with Path("request.json").open("rb") as stream:
        attempt = _read_json(stream, 512)
    if task != {**attempt, "server": server.to_dict()}:
        raise ValueError("Unexpected attempt")
    request = _request(task["request"])
    profile = ConnectProfile(endpoint=server.endpoint, tls=False, allow_insecure=True)
    with profile.session(expected_app_id=server.run.app_id) as spark:
        counts = compute(spark, request)
        if spark.conf.get("spark.app.id") != server.run.app_id:
            raise ValueError("Application changed")
    manifest = {
        "schema_version": 1,
        "request": task["request"],
        "manifest_ref": task["manifest_ref"],
        "run": server.run.to_dict(),
        "counts": counts,
        "committed": True,
    }
    staged = Path("manifest.tmp")
    with staged.open("x") as stream:
        json.dump(manifest, stream)
    staged.rename("manifest.json")


if __name__ == "__main__":
    _run_workload(evaluate)
