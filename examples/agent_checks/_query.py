"""Compatibility entrypoint for the original embedding coverage example."""

from __future__ import annotations

from spark_on_k8s._workspace_query import _run_workload, aggregate, fixture


def main():
    _run_workload(lambda spark, request: aggregate(fixture(spark, request["snapshot_ref"])))


if __name__ == "__main__":
    main()
