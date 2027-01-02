"""Verify what a clean integration environment actually installed, without cluster access."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tomllib
import zipfile
from importlib.metadata import distribution, version
from importlib.util import find_spec
from pathlib import Path
from typing import get_args, get_type_hints

ROOT = Path(__file__).resolve().parents[1]
SDK = "spark-on-k8s"
PACKAGES = {"dbt": "dbt-spark-on-k8s", "gateway": "spark-on-k8s-gateway", "mcp": "spark-on-k8s-mcp"}


def verify_install(package: str, wheel: Path | None, expected: str | None = None) -> dict:
    installed = distribution(package)
    if expected is not None and installed.version != expected:
        raise ValueError(f"{package}: expected {expected}, found {installed.version}")
    record = {"version": installed.version}
    source = json.loads(installed.read_text("direct_url.json") or "{}")
    if wheel is None:
        if source:
            raise ValueError(f"{package}: expected an index installation")
        return record
    if source.get("url") != wheel.resolve().as_uri():
        raise ValueError(f"{package}: expected installation from {wheel.name}")
    # uv need not populate archive_info.hash for local wheels. Compare the installed payload.
    with zipfile.ZipFile(wheel) as archive:
        for path in archive.namelist():
            if path.endswith(("/", ".dist-info/RECORD")):
                continue
            if installed.locate_file(path).read_bytes() != archive.read(path):
                raise ValueError(f"{package}: installed file differs from staged wheel: {path}")
    return {**record, "wheel": wheel.name, "sha256": hashlib.sha256(wheel.read_bytes()).hexdigest()}


def check_dbt(baseline: bool) -> dict:
    from dbt.adapters.spark_on_k8s.credentials import SparkOnK8SCredentials

    methods = set(get_args(get_type_hints(SparkOnK8SCredentials)["method"]))
    gateway = find_spec("spark_on_k8s_dbt.gateway") is not None
    expected = {"thrift", "connect"} if baseline else {"thrift", "connect", "adbc"}
    if methods != expected or gateway == baseline:
        raise ValueError("Unexpected dbt transport or gateway support")
    if gateway:
        from spark_on_k8s_dbt.gateway import GatewayConfig

        for method in ("connect", "adbc"):
            GatewayConfig.parse(
                method,
                {
                    "api_url": "https://gateway.invalid",
                    "endpoint": "sc://gateway.invalid:15002",
                    "credential_file": "/private/token",
                },
            )
    return {"methods": sorted(methods), "gateway": gateway}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("component", choices=PACKAGES)
    parser.add_argument("--wheel", type=Path)
    parser.add_argument("--sdk-wheel", type=Path)
    args = parser.parse_args()
    if not sys.flags.isolated or sys.prefix == sys.base_prefix:
        parser.error("Run inside a fresh virtual environment with python -I")
    if not args.wheel and args.component != "dbt":
        parser.error("Only the published dbt baseline runs without a staged wheel")
    if args.sdk_wheel and args.component != "mcp":
        parser.error("The dbt adapter and gateway require a published SDK")

    project = ROOT / "integrations" / args.component
    declared = tomllib.loads((project / "pyproject.toml").read_text())["project"]["version"]
    packages = tomllib.loads((project / "uv.lock").read_text())["package"]
    (sdk,) = [pkg for pkg in packages if pkg["name"] == SDK]
    package = PACKAGES[args.component]
    evidence = {
        package: verify_install(package, args.wheel, declared if args.wheel else "0.1.2"),
        SDK: verify_install(SDK, args.sdk_wheel, None if args.sdk_wheel else sdk["version"]),
    }
    if args.component == "mcp":
        from spark_on_k8s.client import SparkOnK8S

        live = callable(getattr(SparkOnK8S, "inspect_run", None))
        if live != bool(args.sdk_wheel):
            raise ValueError("Unexpected live inspection API for this SDK")
        evidence["live_inspection"] = live
    else:
        if version("pyspark-client") != "4.3.0":
            raise ValueError("Expected the qualified Spark Connect 4.3.0 client")
        evidence["pyspark-client"] = version("pyspark-client")
        if args.component == "dbt":
            evidence.update(check_dbt(not args.wheel))
        else:
            schema = distribution(package).locate_file("spark_on_k8s_gateway/registry.sql")
            evidence["registry_sha256"] = hashlib.sha256(schema.read_bytes()).hexdigest()
    print(json.dumps(evidence, sort_keys=True))


if __name__ == "__main__":
    main()
