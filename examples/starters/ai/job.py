"""Plan paragraph embeddings and build disjoint training and evaluation datasets."""

from __future__ import annotations

import argparse
import json

from pyspark.sql import SparkSession, Window, functions as F
from retrieval import job as retrieval

# Each chunker revision fixes both the paragraph boundaries and the review policy.
RULES = {"email": r"(?U)\S+@\S+\.\S+", "case_id": r"(?i)\bCASE-[0-9]{4}\b"}
PROFILES = {"paragraphs-v1": ("email",), "paragraphs-v2": ("email", "case_id")}
SCOPE = ["tenant", "policy"]
TRACE_KEY = [*SCOPE, "request_id"]
TRACE = "tenant string, policy string, request_id string, approved boolean, split string, question string"
REFERENCE = "tenant string, policy string, request_id string, label string"


def review(column, profile):
    """Report synthetic rule IDs only. Never copy matched text to review records."""
    if profile not in PROFILES:
        raise ValueError("Unknown paragraph review profile")
    return F.array_compact(
        F.array(*(F.when(F.col(column).rlike(RULES[name]), name) for name in PROFILES[profile]))
    )


def paragraphs(spark, directory):
    manifest, docs = retrieval.load_snapshot(spark, directory)
    checked = docs.withColumn("reasons", review("body", manifest.chunker))
    flagged = F.size("reasons") > 0
    held = checked.where(F.col("eligible") & flagged).select("tenant", "doc", "reasons")
    # Review the whole document, including later paragraphs, before releasing any text.
    allowed = F.col("eligible") & ~flagged
    pieces = F.split("body", r"\r?\n(?:\h*\r?\n)+")
    chunks = (
        checked.where(allowed)
        .select(
            *SCOPE,
            F.col("doc").alias("source_doc"),
            F.posexplode(F.filter(pieces, lambda p: p.rlike(r"(?U)\S"))).alias("ordinal", "text"),
        )
        .withColumn("doc", F.to_json(F.struct("source_doc", "ordinal")))
        .withColumn("digest", F.sha2("text", 256))
        .withColumn("model", F.lit(manifest.model))
        .withColumn("chunker", F.lit(manifest.chunker))
    )
    # Reuse the link planner with one identity per paragraph. Excluded documents
    # produce a single anonymous placeholder, regardless of their paragraph count.
    links = chunks.select(*retrieval.LINK).withColumn("eligible", F.lit(True))
    excluded = checked.where(~allowed).select(F.lit(False).alias("eligible"))
    return manifest, chunks, held, links.unionByName(excluded, allowMissingColumns=True)


def embedding_requests(coverage, batch_size):
    """Choose one representative per missing key and cap batch size within each scope."""
    ordering = Window.partitionBy(*SCOPE, "model", "chunker").orderBy("digest")
    return (
        coverage.where("missing")
        .groupBy(*retrieval.KEY)
        .agg(F.min("doc").alias("doc"))
        .withColumn("request_id", F.sha2(F.to_json(F.struct(*retrieval.KEY)), 256))
        .withColumn("batch", F.floor((F.row_number().over(ordering) - 1) / batch_size))
    )


def refresh(spark, previous, current, inventory, output, batch_size):
    if not 1 <= batch_size <= 1000:
        raise ValueError("Batch size must be between 1 and 1000")
    prior, _, _, old = paragraphs(spark, previous)
    target, chunks, held, new = paragraphs(spark, current)
    schema = ", ".join(f"{name} STRING" for name in retrieval.KEY)
    keys = retrieval.strict_reader(spark).schema(schema).json(inventory)
    changes = retrieval.coverage(old, new, keys)
    chunks.write.parquet(f"{output}/chunks")
    held.write.parquet(f"{output}/review")
    changes.write.parquet(f"{output}/coverage")
    staged = retrieval.strict_reader(spark).parquet(f"{output}/coverage")
    embedding_requests(staged, batch_size).write.parquet(f"{output}/requests")
    counts = (
        staged.agg(
            F.count_if(F.col("action").isin("add", "keep")).alias("eligible_chunks"),
            F.count_if(F.col("action") == "exclude").alias("excluded_documents"),
            F.count_if(F.col("action") == "add").alias("links_to_add"),
            F.count_if(F.col("action") == "remove").alias("links_to_remove"),
        )
        .first()
        .asDict()
    )
    counts["review_documents"] = retrieval.strict_reader(spark).parquet(f"{output}/review").count()
    counts["embedding_requests"] = retrieval.strict_reader(spark).parquet(f"{output}/requests").count()
    provenance = {
        "previous": prior.snapshot,
        "current": target.snapshot,
        "model": target.model,
        "chunker": target.chunker,
        "batch_size": batch_size,
    }
    return counts, provenance


def unique_records(frame, key):
    """Collapse exact retries only. Conflicting approvals or labels must be resolved upstream."""
    records = frame.distinct()
    if records.groupBy(*key).count().where("count > 1").take(1):
        raise ValueError("Conflicting records for the same key")
    return records


def predict(examples):
    """Run a tiny frozen binary logistic classifier in a distributed SQL projection."""
    text = F.lower("question")
    billing = text.rlike(r"\b(invoice|refund|charge)\b").cast("double")
    access = text.rlike(r"\b(login|access|password)\b").cast("double")
    logit = 1.6 * billing - 1.9 * access - 0.1
    return (
        examples.withColumn("p_billing", 1.0 / (1.0 + F.exp(-logit)))
        .withColumn("prediction", F.when(F.col("p_billing") >= 0.5, "billing").otherwise("access"))
        .withColumn("cohort", F.when(F.col("prediction") == F.col("label"), "match").otherwise("mismatch"))
        .select(
            *TRACE_KEY,
            F.create_map(F.lit("question"), "question").alias("inputs"),
            F.create_map(F.lit("expected_response"), "label").alias("expectations"),
            "p_billing",
            "prediction",
            "cohort",
        )
    )


def datasets(traces, references):
    traces = unique_records(traces, ["tenant", "request_id"])
    labels = unique_records(references, TRACE_KEY)
    allowed = traces.where(F.col("approved") & F.col("policy").isin(*retrieval.POLICIES))
    valid = (
        F.col("tenant").rlike(r"(?U)\S")
        & F.col("request_id").rlike(r"(?U)\S")
        & F.col("split").isin("training", "evaluation")
        & F.col("question").rlike(r"(?U)\S")
    )
    if allowed.where(~F.coalesce(valid, F.lit(False))).take(1):
        raise ValueError("Invalid approved trace")
    if labels.where("label IS NULL OR label NOT IN ('billing', 'access')").take(1):
        raise ValueError("Unknown reference label")
    # Java regex defaults to ASCII whitespace. Normalize the full Unicode class
    # so nonbreaking spaces cannot move a holdout into training.
    normalized = F.trim(F.regexp_replace(F.lower("question"), r"(?U)\s+", " "))
    approved = allowed.where(F.size(review("question", "paragraphs-v2")) == 0).withColumn("text", normalized)
    matched = approved.join(labels, TRACE_KEY)
    evaluation = predict(matched.where("split = 'evaluation'"))
    # Reserve even unlabeled evaluation prompts before deduplicating training examples.
    key = [*SCOPE, "text"]
    holdout = approved.where("split = 'evaluation'").select(*key)
    candidates = matched.where("split = 'training'").join(holdout, key, "left_anti")
    training = unique_records(candidates.select(*key, "label"), key)
    unmatched = approved.join(labels, TRACE_KEY, "left_anti")
    return training, evaluation, unmatched


def run(spark, source, output, task="all", batch_size=2):
    if task not in ("all", "refresh", "datasets"):
        raise ValueError("Unknown workload")
    counts, provenance = {}, {"application_id": spark.sparkContext.applicationId}
    if task in ("refresh", "all"):
        metrics, snapshots = refresh(
            spark, f"{source}/previous", f"{source}/current", f"{source}/inventory.json", output, batch_size
        )
        counts.update(metrics)
        provenance.update(snapshots)
    if task in ("datasets", "all"):
        traces = retrieval.strict_reader(spark).schema(TRACE).json(f"{source}/traces.json")
        labels = retrieval.strict_reader(spark).schema(REFERENCE).json(f"{source}/references.json")
        training, evaluation, unmatched = datasets(traces, labels)
        training.write.parquet(f"{output}/training")
        evaluation.write.parquet(f"{output}/evaluation")
        results = retrieval.strict_reader(spark).parquet(f"{output}/evaluation")
        counts.update(
            training_examples=retrieval.strict_reader(spark).parquet(f"{output}/training").count(),
            evaluation_examples=results.count(),
            mismatches=results.where("cohort = 'mismatch'").count(),
            unmatched_requests=unmatched.count(),
        )
        provenance["classifier"] = "support-v1"
    report = {"schema_version": 1, "task": task, **counts}
    # The final manifest identifies staged files only. It never advances an index.
    fields = {**provenance, **report}
    spark.range(1).select(*(F.lit(v).alias(k) for k, v in fields.items())).write.json(f"{output}/manifest")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--task", choices=["all", "refresh", "datasets"], default="all")
    parser.add_argument("--batch-size", type=int, default=2)
    args = parser.parse_args()
    session = SparkSession.builder.appName("ai-workloads").getOrCreate()
    try:
        path = f"{args.output.rstrip('/')}/{session.sparkContext.applicationId}"
        print(json.dumps(run(session, args.source, path, args.task, args.batch_size)), flush=True)
    finally:
        session.stop()
