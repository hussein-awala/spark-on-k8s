"""Verify the synthetic AI starter with Spark and no model service."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path

from ai import job
from pyspark.sql import SparkSession, functions as F


def check_refresh(spark, source, output):
    def read(name):
        return spark.read.parquet(str(output / name))

    chunks = read("chunks").collect()
    assert len(chunks) == 7
    assert {r.source_doc for r in chunks} == {"guide", "faq", "policy"}
    for row in chunks:
        assert json.loads(row.doc) == {"source_doc": row.source_doc, "ordinal": row.ordinal}
        assert hashlib.sha256(row.text.encode()).hexdigest() == row.digest
    assert {r.ordinal: r.text for r in chunks if r.tenant == "A" and r.source_doc == "guide"} == {
        0: "Quick start",
        1: "New instructions",
        2: "Next steps",
    }
    held = read("review")
    assert set(held.columns) == {"tenant", "doc", "reasons"}
    assert {r.doc: r.reasons for r in held.collect()} == {"case": ["case_id"], "pending": ["email"]}

    coverage = read("coverage")
    assert {json.loads(r.doc)["source_doc"] for r in coverage.where("action = 'remove'").collect()} == {
        "guide",
        "pending",
        "archived",
        "revoked",
        "policy",
    }
    assert coverage.where("action = 'exclude' AND doc IS NULL").count() == 3
    requests = read("requests")
    assert set(requests.columns) == {*job.retrieval.LINK, "request_id", "batch"}
    rows = requests.collect()
    assert len({r.request_id for r in rows}) == len(rows) == 5
    assert Counter((r.tenant, r.policy, r.batch) for r in rows) == {
        ("A", "staff-v1", 0): 2,
        ("A", "staff-v1", 1): 1,
        ("A", "private-v1", 0): 1,
        ("B", "staff-v1", 0): 1,
    }
    # The same text is already embedded only for A/staff. Scope changes need new requests.
    common = hashlib.sha256(b"Quick start").hexdigest()
    assert {(r.tenant, r.policy) for r in rows if r.digest == common} == {
        ("A", "private-v1"),
        ("B", "staff-v1"),
    }
    smaller = job.embedding_requests(coverage.repartition(3), batch_size=1).collect()
    assert {(r.request_id, r.doc) for r in smaller} == {(r.request_id, r.doc) for r in rows}

    # Simulate the confirmed index commit and replay against its actual keys.
    committed = str(output / "committed")
    coverage.where("action IN ('add','keep')").select(*job.retrieval.KEY).write.json(committed)
    current = str(source / "current")
    replay, _ = job.refresh(spark, current, current, committed, str(output / "replay"), 2)
    assert replay == {
        "eligible_chunks": 7,
        "excluded_documents": 3,
        "links_to_add": 0,
        "links_to_remove": 0,
        "embedding_requests": 0,
        "review_documents": 2,
    }
    assert not read("replay/requests").take(1)


def check_datasets(spark, source, output):
    training = spark.read.parquet(str(output / "training"))
    # t3 repeats r1 with a nonbreaking space and an em space. It and the
    # unlabeled holdout stay out of training, as do denied and flagged examples.
    assert sorted((r.text, r.label) for r in training.collect()) == [
        ("cannot login", "access"),
        ("how do i request a refund?", "billing"),
    ]
    evaluation = spark.read.parquet(str(output / "evaluation")).collect()
    results = {(r.tenant, r.request_id): r for r in evaluation}
    assert set(results) == {("A", "r1"), ("A", "r2"), ("B", "r1")}
    assert results["A", "r1"].prediction == "billing"
    assert results["B", "r1"].prediction == "access"
    mismatch = results["A", "r2"]
    assert mismatch.cohort == "mismatch" and mismatch.p_billing < 0.5
    assert mismatch.inputs == {"question": "Can I get a discount?"}
    assert mismatch.expectations == {"expected_response": "billing"}

    traces = spark.read.schema(job.TRACE).json(str(source / "traces.json"))
    refs = spark.read.schema(job.REFERENCE).json(str(source / "references.json"))
    # Two distinct request IDs share a normalized question. Their labels must agree.
    conflict = refs.withColumn(
        "label", F.when(F.col("request_id") == "t2", "access").otherwise(F.col("label"))
    )
    try:
        job.datasets(traces, conflict)
    except ValueError as exc:
        assert "Conflicting" in str(exc)
    else:
        raise AssertionError("Conflicting training labels were accepted")
    blank = traces.where("request_id = 't4'").withColumn("question", F.lit("\u2003\u00a0"))
    try:
        job.datasets(blank, refs)
    except ValueError as exc:
        assert "Invalid approved trace" in str(exc)
    else:
        raise AssertionError("A blank Unicode question was accepted")
    test = traces.where("request_id = 't6'")
    assert test.select(job.review("question", "paragraphs-v1")).first()[0] == []
    assert test.select(job.review("question", "paragraphs-v2")).first()[0] == ["case_id"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--spark-version", required=True)
    args = parser.parse_args()
    source = args.project.resolve() / "ai"
    output = args.work_dir.resolve() / "ai"
    spark = SparkSession.builder.config("spark.sql.shuffle.partitions", "2").getOrCreate()
    try:
        assert spark.version == args.spark_version
        result = job.run(spark, str(source), str(output))
        assert result == {
            "schema_version": 1,
            "task": "all",
            "eligible_chunks": 7,
            "excluded_documents": 3,
            "links_to_add": 6,
            "links_to_remove": 5,
            "embedding_requests": 5,
            "review_documents": 2,
            "training_examples": 2,
            "evaluation_examples": 3,
            "mismatches": 1,
            "unmatched_requests": 1,
        }
        receipt = spark.read.json(str(output / "manifest")).first().asDict()
        assert receipt == {
            "application_id": spark.sparkContext.applicationId,
            "previous": "kb-1",
            "current": "kb-2",
            "model": "encoder-v1",
            "chunker": "paragraphs-v2",
            "batch_size": 2,
            "classifier": "support-v1",
            **result,
        }
        check_refresh(spark, source, output)
        check_datasets(spark, source, output)
        print("SPARK_STARTER_OK " + json.dumps({"spark": spark.version, "case": "ai", **result}), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
