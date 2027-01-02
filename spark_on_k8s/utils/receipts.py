"""Local versioned identity files shared by the SDK and CLI."""

from __future__ import annotations

import json
import os
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import Literal

_MAX_RECEIPT_BYTES = 64 * 1024


@contextmanager
def receipt_writer(destination: Path | None, *, field: str = "run"):
    """Check local storage before submission and publish without replacing an existing file."""
    if field not in {"run", "server"}:
        raise ValueError("Unsupported receipt field")
    if destination is None:
        yield lambda run: None
        return
    with private_json_writer(destination, "Receipt", _MAX_RECEIPT_BYTES) as publish:
        yield lambda run: publish({"schema_version": 1, field: run.to_dict()})


@contextmanager
def private_json_writer(destination: Path, label: str, limit: int):
    """Preflight a new path and publish one private document atomically."""
    destination = destination.expanduser().absolute()
    if os.path.lexists(destination):
        raise FileExistsError(f"{label} destination already exists; choose a new file")
    descriptor, temporary = tempfile.mkstemp(prefix=f".spark-{label.lower()}-", dir=destination.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            attempted = False

            def write(document):
                nonlocal attempted
                if attempted:
                    raise FileExistsError("Publication already attempted")
                attempted = True
                json.dump(document, stream, allow_nan=False)
                stream.write("\n")
                if stream.tell() > limit:
                    raise ValueError(f"{label} exceeds {limit // 1024} KiB")
                stream.flush()
                os.fsync(stream.fileno())
                # Hard-link publication is atomic and never replaces an existing path.
                os.link(temporary, destination)

            yield write
    finally:
        os.unlink(temporary)


def _receipt_object(pairs):
    # Resource identity must be independent of JSON parser key ordering.
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON keys in run receipt")
    return result


def read_receipt(path: str | Path, *, field: Literal["run", "server"]) -> object:
    """Read one bounded envelope, preserving each format's version 1 field rules."""
    with Path(path).expanduser().open("rb") as stream:
        data = stream.read(_MAX_RECEIPT_BYTES + 1)
    if len(data) > _MAX_RECEIPT_BYTES:
        name = "Run" if field == "run" else "Connect server"
        raise ValueError(f"{name} receipt exceeds 64 KiB")
    try:
        document = json.loads(data, object_pairs_hook=_receipt_object)
    except ValueError:
        if field == "run":
            raise
        raise ValueError("Invalid Connect server receipt JSON") from None
    if (
        not isinstance(document, dict)
        or type(document.get("schema_version")) is not int
        or document["schema_version"] != 1
        or (field == "server" and set(document) != {"schema_version", "server"})
    ):
        name = "run" if field == "run" else "Connect server"
        raise ValueError(f"Expected a version 1 {name} receipt")
    return document.get(field)
