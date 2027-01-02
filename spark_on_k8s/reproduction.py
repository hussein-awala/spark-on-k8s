"""Offline comparison of an observed attempt with a trusted SparkJob (experimental)."""

from __future__ import annotations

import hashlib
import logging
import re
from typing import TYPE_CHECKING

from spark_on_k8s.evidence import driver_facts, validate_bundle
from spark_on_k8s.utils.spark_app_status import DriverIdentityMismatch

if TYPE_CHECKING:
    from spark_on_k8s.jobs import JobSpec


def plan_reproduction(bundle: dict, job: JobSpec) -> dict:
    """Compare the original profile before preparing an isolated test. Never submit or emit a manifest."""
    bundle = validate_bundle(bundle)
    original = bundle["facts"]
    namespace = bundle["run"]["namespace"]
    if job.spec.get("namespace", "default") != namespace or (
        job.spec.get("spark_conf", {}).get("spark.kubernetes.namespace", namespace) != namespace
    ):
        raise DriverIdentityMismatch("The job namespace differs from the recorded namespace")

    # Use the normal offline planner with a private logger. Name normalization
    # warnings can otherwise disclose identifiers even on a failed comparison.
    client = job.client()
    client.logger = logging.Logger(__name__, level=logging.CRITICAL)
    plan = client.plan_app(**job.to_submit_kwargs())
    pod = next(item for item in plan.resources if item["kind"] == "Pod")
    proposed = driver_facts(pod)
    # Also match the source values. An override of spark.app.name, for
    # example, must not make an unrelated job with the same entry point fit.
    for field, value in (("app_name_sha256", job.name), ("app_path_sha256", job.spec["app_path"])):
        if (
            original[field] != proposed[field]
            or original[field] != hashlib.sha256(value.encode()).hexdigest()
        ):
            raise DriverIdentityMismatch("Cannot match the recorded application name and path")

    reference = original["driver_image_sha256"]
    candidate = proposed["driver_image_sha256"]
    image = "unknown"
    if reference and candidate:
        image = "same" if reference == candidate else "changed"
    pinned = (
        candidate == hashlib.sha256(job.spec["image"].encode()).hexdigest()
        and re.search(r"@sha256:[0-9a-f]{64}\Z", job.spec["image"]) is not None
    )
    changes = []
    unknown = []
    for field in sorted(original):
        if field.endswith("_sha256"):
            continue
        before, after = original[field], proposed[field]
        if before == after:
            continue
        if before is None or after is None:
            unknown.append(field)
        else:
            changes.append({"field": field, "recorded": before, "proposed": after})

    checks = [
        "verify_original_code_arguments_and_dependencies",
        "verify_input_snapshot_and_prior_output_commit",
        "isolate_namespace_credentials_and_output_destinations",
        "review_admission_and_capacity",
    ]
    if image != "same" or not pinned:
        checks.append("resolve_original_image_digest")
    if changes or unknown:
        checks.append("reconcile_settings")
    return {
        "plan_only": True,
        "recorded_driver_phase": bundle["incident"]["driver_phase"],
        "matched": ["namespace", "application_name", "application_path"],
        "driver_image_reference": image,
        "proposed_digest_pinned": pinned,
        "runtime_image_verified": False,
        "changed_settings": changes,
        "uncomparable_settings": unknown,
        "proposed_peak_requests": plan.capacity["total_requests"]["maximum"],
        "required_checks": checks,
    }
