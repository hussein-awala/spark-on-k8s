from __future__ import annotations

from pathlib import Path

import click

from spark_on_k8s.utils.receipts import receipt_writer as receipt_writer
from spark_on_k8s.utils.run import RunHandle

receipt_option = click.option(
    "--receipt-file",
    type=click.Path(dir_okay=False, path_type=Path),
    help="Atomically save the run identity before waiting. The destination must not exist.",
)


def read_receipt(path: Path) -> RunHandle:
    return RunHandle.from_receipt(path)
