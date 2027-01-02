"""Stage an access-aware retrieval refresh. No model calls or index mutations."""

from __future__ import annotations

import argparse
import json

from pyspark.sql import SparkSession, functions as F

MANIFEST = "snapshot STRING, complete BOOLEAN, records LONG, model STRING, chunker STRING"
DOCUMENT = "snapshot STRING, tenant STRING, doc STRING, policy STRING, body STRING"
KEY = ["tenant", "policy", "model", "chunker", "digest"]
LINK = ["doc", *KEY]
# Each revision denotes an exact set of readers within a tenant. Deny unknown scopes.
POLICIES = ("staff-v1", "private-v1")


def strict_reader(spark):
    return spark.read.options(mode="FAILFAST", ignoreMissingFiles=False, ignoreCorruptFiles=False)


def load_snapshot(spark, directory):
    """Read and validate the complete source before deriving document or chunk links."""
    base = directory.rstrip("/")
    manifests = strict_reader(spark).schema(MANIFEST).json(f"{base}/manifest.json").take(2)
    if len(manifests) != 1:
        raise ValueError("Expected exactly one snapshot manifest")
    manifest = manifests[0]
    if not (
        manifest.complete
        and manifest.records is not None
        and manifest.records > 0
        and all((manifest[field] or "").strip() for field in ("snapshot", "model", "chunker"))
    ):
        raise ValueError("Expected a complete, nonempty snapshot and explicit revisions")

    documents = strict_reader(spark).schema(DOCUMENT).json(f"{base}/documents.json")
    eligible = F.coalesce(F.col("policy").isin(*POLICIES), F.lit(False))
    valid = (
        (F.col("snapshot") == manifest.snapshot)
        & F.col("tenant").rlike(r"(?U)\S")
        & F.col("doc").rlike(r"(?U)\S")
        & (~eligible | F.col("body").rlike(r"(?U)\S"))
    )
    counts = documents.agg(
        F.count("*").alias("records"),
        F.countDistinct("tenant", "doc").alias("unique_docs"),
        F.count_if(valid).alias("valid"),
    ).first()
    if any(n != manifest.records for n in counts):
        raise ValueError("Snapshot records are invalid, duplicated or incomplete")
    return manifest, documents.withColumn("eligible", eligible)


def snapshot(spark, directory):
    manifest, documents = load_snapshot(spark, directory)
    return manifest, documents.select(
        "tenant",
        "doc",
        "policy",
        F.lit(manifest.model).alias("model"),
        F.lit(manifest.chunker).alias("chunker"),
        F.sha2("body", 256).alias("digest"),
        "eligible",
    )


def coverage(previous, current, inventory):
    """Produce one row per current document plus a removal for each obsolete link."""
    old = previous.where("eligible").select(*LINK).withColumn("was_linked", F.lit(True))
    new = current.where("eligible").select(*LINK).withColumn("wanted", F.lit(True))
    present = inventory.select(*KEY).distinct().withColumn("present", F.lit(True))
    changes = (
        old.join(new, LINK, "full")
        .join(present, KEY, "left")
        .select(
            *LINK,
            F.when(F.col("wanted").isNull(), "remove")
            .when(F.col("was_linked").isNull(), "add")
            .otherwise("keep")
            .alias("action"),
            (F.col("wanted").isNotNull() & F.col("present").isNull()).alias("missing"),
        )
    )
    # Preserve counts for the audit without carrying revoked content or source IDs.
    excluded = current.where("NOT eligible").select(
        F.lit("exclude").alias("action"), F.lit(False).alias("missing")
    )
    return changes.unionByName(excluded, allowMissingColumns=True)


def run(spark, previous: str, current: str, inventory: str, output: str):
    """Plan against immutable inputs. Use a fresh staging directory for every attempt."""
    prior, old = snapshot(spark, previous)
    target, new = snapshot(spark, current)
    schema = ", ".join(f"{name} STRING" for name in KEY)
    keys = strict_reader(spark).schema(schema).json(inventory)
    output = output.rstrip("/")
    coverage(old, new, keys).write.parquet(f"{output}/coverage")
    staged = strict_reader(spark).parquet(f"{output}/coverage")
    # A worker can retrieve one representative document per missing key from the
    # authorized snapshot. Recheck access and digest before sending any text.
    requests = staged.where("missing").groupBy(*KEY).agg(F.min("doc").alias("doc"))
    requests.write.parquet(f"{output}/requests")
    eligible = F.col("action").isin("add", "keep")
    summary = (
        staged.agg(
            F.count_if(F.col("action") != "remove").alias("source_records"),
            F.count_if(eligible).alias("eligible_links"),
            F.countDistinct(F.when(eligible, F.struct(*KEY))).alias("eligible_keys"),
            F.count_if(F.col("action") == "exclude").alias("excluded_records"),
            F.count_if(F.col("action") == "add").alias("links_to_add"),
            F.count_if(F.col("action") == "remove").alias("links_to_remove"),
        )
        .first()
        .asDict()
    )
    summary["missing_keys"] = strict_reader(spark).parquet(f"{output}/requests").count()
    summary["publish_allowed"] = summary["eligible_keys"] > 0 and not any(
        summary[field] for field in ("missing_keys", "links_to_add", "links_to_remove")
    )
    report = {"schema_version": 1, "operation": "embedding_coverage", **summary}
    # Write private provenance last. This marks a staged plan, never an index commit.
    manifest = {
        "application_id": spark.sparkContext.applicationId,
        "previous": prior.snapshot,
        "current": target.snapshot,
        "model": target.model,
        "chunker": target.chunker,
        **report,
    }
    spark.range(1).select(*(F.lit(v).alias(k) for k, v in manifest.items())).write.json(f"{output}/manifest")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous", required=True, help="Last committed snapshot directory")
    parser.add_argument("--current", required=True, help="New complete snapshot directory")
    parser.add_argument("--inventory", required=True, help="JSON keys of available vectors")
    parser.add_argument("--output", required=True, help="Staging prefix shared by driver and executors")
    args = parser.parse_args()
    session = SparkSession.builder.appName("retrieval-plan").getOrCreate()
    try:
        path = f"{args.output.rstrip('/')}/{session.sparkContext.applicationId}"
        print(json.dumps(run(session, args.previous, args.current, args.inventory, path)), flush=True)
    finally:
        session.stop()
