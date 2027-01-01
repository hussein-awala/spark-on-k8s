from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path

from pyspark.sql import SparkSession


def load_job(path: Path):
    spec = importlib.util.spec_from_file_location("starter_job", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def check_etl(spark, project: Path, output: Path):
    job = load_job(project / "etl/job.py")
    expected_daily = [("2026-01-01", "FR", 2, 1750), ("2026-01-02", "US", 1, 2000)]
    for _ in range(2):
        summary = job.run(spark, str(project / "etl/orders.json"), str(output))
        assert summary == {"input_events": 9, "rejected_events": 4, "orders": 4}, summary
        daily = spark.read.parquet(str(output / "daily_revenue")).orderBy("order_date", "country").collect()
        assert [
            (str(row.order_date), row.country, row.orders, row.revenue_cents) for row in daily
        ] == expected_daily
        clean = spark.read.parquet(str(output / "clean_orders"))
        assert clean.where("order_id = 'o1'").first().amount_cents == 1250
        rejected = spark.read.parquet(str(output / "quarantine"))
        assert {row.rejection_reason for row in rejected.collect()} == {
            "invalid_amount",
            "invalid_country",
            "invalid_timestamp",
            "invalid_order_timestamp",
        }
    return {"case": "etl", "replays": 2, "daily_revenue": expected_daily}


def check_lakehouse(spark, project: Path):
    job = load_job(project / "lakehouse/job.py")
    source = project / "lakehouse"
    first = job.run(spark, str(source / "initial.json"), str(source / "updates.json"))
    assert first["orders"] == 3
    assert first["before_snapshot"] != first["after_snapshot"]
    previous = spark.sql(
        f"SELECT order_id, amount_cents FROM {job.TABLE} VERSION AS OF {first['before_snapshot']}"
    )
    assert sorted((row.order_id, row.amount_cents) for row in previous.collect()) == [
        ("o1", 1000),
        ("o2", 500),
    ]
    expected = [("o1", 1250), ("o2", 500), ("o3", 2000)]
    assert sorted((row.order_id, row.amount_cents) for row in spark.table(job.TABLE).collect()) == expected
    second = job.run(spark, str(source / "initial.json"), str(source / "updates.json"))
    assert second["orders"] == 3
    assert sorted((row.order_id, row.amount_cents) for row in spark.table(job.TABLE).collect()) == expected
    # Replaying the batch must not revert the latest value or duplicate inserted orders.
    assert spark.table(job.TABLE).select("order_id").distinct().count() == 3
    return {"case": "iceberg", "replays": 2, "orders": expected, "initial_snapshot": first["before_snapshot"]}


def check_retrieval(spark, project: Path, output: Path):
    source = project / "retrieval"
    job = load_job(source / "job.py")
    current = source / "current"
    inventory = source / "inventory.json"

    def plan(name, previous, desired, available):
        return job.run(spark, str(previous), str(desired), str(available), str(output / name))

    first = plan("refresh", source / "previous", current, inventory)
    assert first == {
        "operation": "embedding_coverage",
        "schema_version": 1,
        "source_records": 7,
        "eligible_links": 6,
        "eligible_keys": 4,
        "excluded_records": 1,
        "missing_keys": 3,
        "links_to_remove": 4,
        "links_to_add": 5,
        "publish_allowed": False,
    }, first
    manifest = spark.read.json(str(output / "refresh/manifest")).first().asDict()
    assert manifest == {
        "application_id": spark.sparkContext.applicationId,
        "previous": "s1",
        "current": "s2",
        "model": "m1",
        "chunker": "c1",
        **first,
    }

    coverage = spark.read.parquet(str(output / "refresh/coverage"))
    rows = coverage.collect()
    # Edited, deleted, revoked and re-scoped links must all leave the old audience.
    assert {(r.tenant, r.doc, r.policy) for r in rows if r.action == "remove"} == {
        ("A", doc, "staff-v1") for doc in "bcde"
    }
    assert {(r.tenant, r.doc) for r in rows if r.action == "add"} == {
        ("A", "b"),
        ("A", "e"),
        ("A", "f"),
        ("A", "g"),
        ("B", "a"),
    }
    assert [(r.tenant, r.doc) for r in rows if r.action == "keep"] == [("A", "a")]
    assert all(not r.missing for r in rows if r.action in {"remove", "exclude"})
    excluded = [r for r in rows if r.action == "exclude"]
    assert len(excluded) == 1 and all(excluded[0][field] is None for field in job.LINK)
    assert "body" not in coverage.columns
    requests = spark.read.parquet(str(output / "refresh/requests"))
    assert set(requests.columns) == set(job.LINK)
    # A/f reuses A/a. Identical text from B/a needs its own vector. A/b and
    # A/g share a single request. A/e changed audience despite unchanged text.
    assert {(r.tenant, r.doc, r.policy) for r in requests.collect()} == {
        ("A", "b", "staff-v1"),
        ("A", "e", "private-v1"),
        ("B", "a", "staff-v1"),
    }
    # Replaying the same source with an incomplete inventory still requests repairs.
    partial = plan("partial", current, current, inventory)
    assert partial == {**first, "links_to_add": 0, "links_to_remove": 0}
    committed = output / "committed"
    coverage.where("action IN ('add', 'keep')").select(*job.KEY).write.json(str(committed))
    replay = plan("replay", current, current, committed)
    assert replay == {**partial, "missing_keys": 0, "publish_allowed": True}
    assert spark.read.parquet(str(output / "replay/requests")).count() == 0

    manifest = json.loads((current / "manifest.json").read_text())
    documents = (current / "documents.json").read_text().splitlines()

    def fixture(name, lines, **metadata):
        path = output / name
        path.mkdir()
        (path / "manifest.json").write_text(json.dumps({**manifest, **metadata}))
        (path / "documents.json").write_text("\n".join(lines))
        return path

    for revision in ["model", "chunker"]:
        changed = fixture(revision, documents, **{revision: "v2"})
        result = plan("new-" + revision, current, changed, committed)
        assert result == {**first, "links_to_add": 6, "links_to_remove": 6, "missing_keys": 4}
    # An unrecognized audience is denied even when the document was present.
    denied = fixture("denied", [json.dumps({**json.loads(documents[0]), "policy": "unknown"})], records=1)
    result = plan("denied-replay", denied, denied, committed)
    assert result == {
        **replay,
        "source_records": 1,
        "eligible_keys": 0,
        "eligible_links": 0,
        "excluded_records": 1,
        "publish_allowed": False,
    }
    for invalid in [
        fixture("unconfirmed", documents, complete=False),
        fixture("empty", [], records=0),
        fixture("missing-revision", documents, model=None),
        fixture("missing-text", [json.dumps({**json.loads(documents[0]), "body": None})], records=1),
        fixture("truncated", documents[:-1]),
        fixture("duplicate", [*documents[:-1], documents[0]]),
        fixture("wrong-snapshot", documents, snapshot="unexpected"),
    ]:
        try:
            job.snapshot(spark, str(invalid))
        except ValueError as exc:
            assert "snapshot" in str(exc).lower()
        else:
            raise AssertionError(f"Accepted invalid snapshot {invalid.name}")
    return {"case": "retrieval", "refresh": first, "replay": replay}


def main():
    parser = argparse.ArgumentParser(description="Execute and verify the starter outputs using real Spark")
    parser.add_argument("--case", choices=["etl", "iceberg", "retrieval"], required=True)
    parser.add_argument("--project", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--spark-version", required=True)
    args = parser.parse_args()
    args.project = args.project.resolve()
    args.work_dir = args.work_dir.resolve()
    args.work_dir.mkdir(parents=True, exist_ok=True)
    builder = SparkSession.builder.config("spark.sql.shuffle.partitions", "2")
    if args.case == "iceberg":
        builder = builder.config(
            "spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )
        builder = builder.config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        builder = builder.config("spark.sql.catalog.lakehouse.type", "hadoop")
        builder = builder.config(
            "spark.sql.catalog.lakehouse.warehouse", (args.work_dir / "warehouse").as_uri()
        )
    spark = builder.getOrCreate()
    try:
        assert spark.version == args.spark_version
        if args.case == "etl":
            result = check_etl(spark, args.project, args.work_dir / "etl")
        elif args.case == "retrieval":
            result = check_retrieval(spark, args.project, args.work_dir / "retrieval")
        else:
            result = check_lakehouse(spark, args.project)
        print("SPARK_STARTER_OK " + json.dumps({"spark": spark.version, **result}), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
