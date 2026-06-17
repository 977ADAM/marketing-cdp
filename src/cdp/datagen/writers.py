from __future__ import annotations

import csv
from collections import defaultdict
from dataclasses import fields
from pathlib import Path
from typing import Callable

from cdp.datagen.models import to_row


def _fieldnames(record) -> list[str]:
    return [f.name for f in fields(record)]


def write_csv(records: list, path) -> None:
    if not records:
        return
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    names = _fieldnames(records[0])
    with path.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=names)
        writer.writeheader()
        for r in records:
            writer.writerow(to_row(r))


def write_partitioned(records: list, out_dir, prefix: str, date_key: Callable) -> None:
    if not records:
        return
    out_dir = Path(out_dir)
    groups: dict = defaultdict(list)
    for r in records:
        groups[date_key(r)].append(r)
    for day, group in groups.items():
        write_csv(group, out_dir / f"{prefix}_{day.isoformat()}.csv")
