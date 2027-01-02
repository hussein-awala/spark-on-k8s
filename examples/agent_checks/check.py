"""Compatibility wrapper for the original embedding coverage example."""

from __future__ import annotations

import argparse
import json
import sys
from contextlib import redirect_stdout
from importlib.metadata import version
from pathlib import Path

from spark_on_k8s import workspace as sdk

EXPECTED = sdk._COVERAGE
SERVER = sdk._config()
_CreationTimeout = sdk._CreationTimeout
verify = sdk._verify
read_json = sdk._read_json


def run(client, request, directory=None):
    request = sdk._request(request)
    if request["check"] != "embedding_coverage":
        raise ValueError("This example accepts only embedding_coverage")
    if directory is None:
        return sdk._preview(client, request, sdk._config())
    worker = str(Path(__file__).with_name("_query.py").resolve())
    return sdk._execute(client, request, directory, version, [worker])


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--execute", type=Path, metavar="NEW_PRIVATE_DIRECTORY")
    args = parser.parse_args()
    client = sdk._operator()
    try:
        with redirect_stdout(sys.stderr):
            result = run(client, read_json(sys.stdin.buffer, 512), args.execute)
    except (Exception, KeyboardInterrupt) as error:
        print(
            f"Check failed ({type(error).__name__}). Reconcile any resources before retrying.",
            file=sys.stderr,
        )
        print(json.dumps({"state": "unverified", "publish_allowed": False}))
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
