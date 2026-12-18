"""Single-writer, restartable partition replacement for local files or BlobServiceClient."""
import os
from dataclasses import dataclass
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .reconciliation import COLUMNS, FACT, KEYS, KPI, STATUSES, ZERO, monthly_kpis, reconcile

FACT_TABLE = "fact_order_reconciliation"
KPI_TABLE = "agg_state_monthly_kpis"


@dataclass
class GoldResult:
    batch_id: str
    run_id: str
    fact_rows: int
    kpi_rows: int
    counts: dict[str, int]
    expected_total: Decimal
    paid_total: Decimal
    affected_partitions: list[tuple[int, int]]


class LocalLake:
    def __init__(self, root):
        self.root = Path(root)

    def read(self, path):
        try:
            return (self.root / path).read_bytes()
        except FileNotFoundError:
            return None

    def replace(self, path, data):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = NamedTemporaryFile(dir=target.parent, delete=False)
        staging = Path(tmp.name)
        try:
            with tmp:
                tmp.write(data)
            staging.replace(target)
        finally:
            staging.unlink(missing_ok=True)


class BlobLake:
    def __init__(self, client):
        self.client = client

    def blob(self, path):
        layer, name = path.split("/", 1)
        return self.client.get_blob_client(os.getenv(layer.upper() + "_CONTAINER", layer), name)

    def read(self, path):
        from azure.core.exceptions import ResourceNotFoundError
        try:
            return self.blob(path).download_blob().readall()
        except ResourceNotFoundError as exc:
            if exc.error_code != "BlobNotFound":
                raise
            return None

    def replace(self, path, data):
        self.blob(path).upload_blob(data, overwrite=True)


def _read(lake, path, columns):
    data = lake.read(path)
    if data is None:
        return pd.DataFrame(columns=columns)
    return pq.read_table(pa.BufferReader(data), columns=columns).to_pandas()


def _write(lake, path, frame, schema):
    table = pa.Table.from_pandas(frame, schema=schema, preserve_index=False)
    buf = pa.BufferOutputStream()
    pq.write_table(table, buf, compression="snappy")
    lake.replace(path, buf.getvalue().to_pybytes())


def _silver(lake, partitions, ids):
    frames = {}
    for entity, columns in COLUMNS.items():
        parts = []
        for year, month in partitions:
            path = f"silver/{entity}/year={year:04}/month={month:02}/data.parquet"
            frame = _read(lake, path, columns)
            if entity != "customers":
                frame = frame[frame.order_id.isin(ids)]
            if not frame.empty:
                parts.append(frame)
        frames[entity] = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=columns)
    return frames


def process_gold(silver_result, storage_client):
    """Pass a SilverResult mapping or object and a BlobServiceClient or LocalLake."""
    field = silver_result.__getitem__ if isinstance(silver_result, Mapping) else (
        lambda name: getattr(silver_result, name))
    lake = storage_client if isinstance(storage_client, LocalLake) else BlobLake(storage_client)
    ids = set(field("affected_order_ids"))
    partitions = sorted({(int(y), int(m)) for y, m in field("affected_partitions")})
    batch = field("batch_id")
    counts = dict.fromkeys(STATUSES, 0)
    audit = GoldResult(batch, field("run_id"), 0, 0, counts, ZERO, ZERO, partitions)
    if not ids:
        audit.affected_partitions = []
        return audit

    # Read complete snapshots, including earlier payments, before publishing anything.
    frames = _silver(lake, partitions, ids)
    fresh = reconcile(**frames, batch_id=batch)
    if not set(map(tuple, fresh[KEYS].values)).issubset(partitions):
        raise ValueError("SilverResult omits a destination partition")
    missing = ids - set(fresh.order_id) - set(frames["order_items"].order_id)
    if missing:
        raise ValueError(f"{len(missing)} affected IDs absent from Silver")

    for year, month in partitions:
        suffix = f"purchase_year={year:04}/purchase_month={month:02}/data.parquet"
        path = f"gold/{FACT_TABLE}/{suffix}"
        current = _read(lake, path, FACT.names)
        keep = current[~current.order_id.isin(ids)]
        changed = fresh[(fresh.purchase_year == year) & (fresh.purchase_month == month)]
        if keep.empty:
            facts = changed
        elif changed.empty:
            facts = keep
        else:
            facts = pd.concat([keep, changed], ignore_index=True)
        facts = facts.sort_values("order_id").reset_index(drop=True)
        if facts.order_id.duplicated().any():
            raise ValueError("Duplicate Gold order_id")
        kpis = monthly_kpis(facts)
        _write(lake, path, facts, FACT)
        if (year, month) != (0, 0):
            _write(lake, f"gold/{KPI_TABLE}/{suffix}", kpis, KPI)
        audit.fact_rows += len(facts)
        audit.kpi_rows += len(kpis)
        audit.expected_total += facts.expected_total.sum()
        audit.paid_total += facts.paid_total.sum()
        for status, count in facts.reconciliation_status.value_counts().items():
            counts[status] += int(count)
    return audit
