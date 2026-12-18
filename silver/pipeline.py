"""Silver orchestration. The caller serializes runs and retries interrupted runs first."""
import io
import json
import re
import time
from datetime import datetime, timezone

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .core import FIELDS, KEYS, PURCHASE, QUARANTINE, merge, partition, schema, validate_csv


def _parquet(frame, layout):
    buf = io.BytesIO()
    table = pa.Table.from_pandas(frame, schema=layout, preserve_index=False)
    pq.write_table(table.replace_schema_metadata(), buf, compression="snappy")
    return buf.getvalue()


def _check(manifest):
    def safe(component):
        return isinstance(component, str) and re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", component)

    if (manifest["schema_version"] != 1 or not manifest["files"]
            or not all(safe(manifest[k]) for k in ("batch_id", "run_id"))):
        raise ValueError("Invalid batch manifest")
    datetime.fromisoformat(manifest["created_at"])
    for f in manifest["files"]:
        if (f["entity"] not in FIELDS or not all(map(safe, f["path"].split("/")))
                or type(f["expected_rows"]) is not int or f["expected_rows"] < 0):
            raise ValueError("Invalid file entry")


def _load(manifest, storage):
    inputs, rejects = {}, {}
    batch, run = manifest["batch_id"], manifest["run_id"]
    now = datetime.now(timezone.utc)
    for f in manifest["files"]:
        entity, path = f["entity"], f["path"]
        valid, bad = validate_csv(entity, storage.read(f"bronze/{batch}/{run}/{path}"))
        if len(valid) + len(bad) != f["expected_rows"]:
            raise ValueError(f"Row count mismatch: {path}")
        inputs.setdefault(entity, []).append(valid)
        for record in bad:
            record.update(source_file=path, batch_id=batch, run_id=run,
                          entity_name=entity, quarantined_at=now)
            rejects.setdefault(entity, []).append(record)
    return inputs, rejects


def _plan(manifest, storage):
    inputs, rejects = _load(manifest, storage)
    paths, writes, deletes, metrics = {}, {}, [], {}
    affected, months = set(), set()
    batch, run = manifest["batch_id"], manifest["run_id"]
    # Orders are resolved first even if the manifest lists payments first.
    for entity, fields in FIELDS.items():
        prefix = f"silver/{entity}"
        existing = {}
        for name in storage.list(prefix):
            match = re.fullmatch(prefix + r"/year=(\d{4})/month=(\d{2})/data.parquet", name)
            if match:
                table = pq.ParquetFile(io.BytesIO(storage.read(name))).read()
                existing[tuple(map(int, match.groups()))] = table.to_pandas()
        # Merge only source fields. Partitioning re-derives purchase timestamps
        # from orders, including for previously unmatched payments.
        source_frames = [part[list(fields)] for part in existing.values()]
        old = (pd.concat(source_frames, ignore_index=True) if existing
               else pd.DataFrame(columns=list(fields)))
        incoming = (pd.concat(inputs[entity], ignore_index=True) if entity in inputs
                    else old.iloc[:0])
        merged, delta, stats = merge(entity, old, incoming)
        bad = rejects.get(entity, [])
        stats.update(rows_received=len(incoming) + len(bad), rows_quarantined=len(bad))
        metrics[entity] = stats
        if bad:
            q = f"quarantine/{entity}/{batch}"
            # Immutable logical batches: retain the first run's evidence on replay.
            if not any(p.endswith("/rows.parquet") for p in storage.list(q)):
                writes[f"{q}/{run}/rows.parquet"] = _parquet(pd.DataFrame(bad), QUARANTINE)
        if entity == "orders":
            orders = merged
            if not delta.empty:
                index = ["order_id", "customer_id", PURCHASE]
                layout = pa.schema({k: fields[k] for k in index})
                writes["control/order_partition_index/data.parquet"] = _parquet(orders[index], layout)
        if entity == "customers":
            affected.update(orders.loc[orders.customer_id.isin(delta.customer_id), "order_id"])
        else:
            affected.update(delta.order_id)

        groups = partition(entity, merged, orders)
        paths[entity] = []
        for year, month in sorted(existing.keys() | groups.keys()):
            key = year, month
            path = f"{prefix}/year={year:04d}/month={month:02d}/data.parquet"
            if key not in groups:
                deletes.append(path)
            else:
                paths[entity].append(path)
                part = groups[key].sort_values(KEYS[entity]).reset_index(drop=True)
                if key in existing:
                    previous = existing[key].sort_values(KEYS[entity]).reset_index(drop=True)
                    # Arrow compares values without pandas extension dtype differences.
                    layout = schema(entity)
                    if pa.Table.from_pandas(previous, schema=layout, preserve_index=False).equals(
                            pa.Table.from_pandas(part, schema=layout, preserve_index=False)):
                        continue
                writes[path] = _parquet(part, schema(entity))
            months.add(key)

    result = dict(batch_id=batch, run_id=run, affected_order_ids=sorted(affected),
                  affected_partitions=[list(k) for k in sorted(months)],
                  silver_paths=paths, by_entity=metrics)
    for field in metrics["orders"]:
        result[field] = sum(m[field] for m in metrics.values())
    return result, writes, deletes


def process_silver(manifest, storage):
    """Accept a v1 dict or logical Bronze manifest path. Return a JSON-ready SilverResult."""
    start = time.monotonic()
    if isinstance(manifest, str):
        if not re.fullmatch(r"bronze/[\w-]+/[\w-]+/manifest\.json", manifest):
            raise ValueError("Invalid Bronze manifest path")
        path = manifest
        manifest = json.loads(storage.read(path))
        if path != f"bronze/{manifest['batch_id']}/{manifest['run_id']}/manifest.json":
            raise ValueError("Manifest location mismatch")
    _check(manifest)
    journal = f"control/silver_runs/{manifest['batch_id']}/{manifest['run_id']}"
    previous = storage.list(journal)
    if journal + "/done.json" in previous:
        return json.loads(storage.read(journal + "/done.json"))

    result, writes, deletes = _plan(manifest, storage)
    pending = journal + "/pending.json"
    if pending in previous:
        result = json.loads(storage.read(pending))
    else:
        storage.write(pending, json.dumps(result).encode())
    for name, payload in writes.items():
        storage.write(name, payload)
    for name in deletes:
        storage.delete(name)
    result["duration_seconds"] = round(time.monotonic() - start, 4)
    storage.write(journal + "/done.json", json.dumps(result).encode())
    return result
