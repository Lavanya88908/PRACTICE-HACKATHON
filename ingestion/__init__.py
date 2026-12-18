"""ChronosLedger Bronze ingestion."""

import hashlib
import json
import logging
import os
import random
import re
import time
import uuid
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
PAY = "order_payments"
ENTITIES = ("orders", "order_items", "customers", PAY)
BATCHES = {"batch_001": ENTITIES, "batch_002": ("orders", "order_items", PAY)}
logger = logging.getLogger(__name__)


def log(event, **fields):
    logger.info(json.dumps(dict(event=event, **fields)))


def filename(entity):
    return f"olist_{entity}_dataset.csv"


def read_sources(source):
    def read(stream):
        return pd.read_csv(stream, dtype=str, keep_default_na=False, encoding="utf-8")

    if source.is_dir():
        return {e: read(source / filename(e)) for e in ENTITIES}
    with ZipFile(source) as archive:
        return {e: read(archive.open(filename(e))) for e in ENTITIES}


def manifest(batch_id, files, run_id):
    return dict(schema_version=1, batch_id=batch_id, run_id=run_id, files=files,
                created_at=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"))


def write_batch(folder, batch_id, tables):
    folder.mkdir(parents=True, exist_ok=True)
    files = []
    for entity in BATCHES[batch_id]:
        path = folder / filename(entity)
        frame = tables[entity]
        frame.to_csv(path, index=False, lineterminator="\n")
        files.append(dict(entity=entity, path=path.name, expected_rows=len(frame),
                          sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    metadata = manifest(batch_id, files, "local")
    (folder / "manifest.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    return {f["entity"]: f["expected_rows"] for f in files}


def generate_batches(raw_dir, seed=42, batch_dir=ROOT / "data/batches"):
    start = time.monotonic()
    source = Path(raw_dir).resolve()
    for bid, entities in BATCHES.items():
        destination = Path(batch_dir) / bid
        for name in ["manifest.json", *map(filename, entities)]:
            path = destination / name
            if path.resolve().parent == source or path.resolve() == source:
                raise ValueError("Batch output overlaps input")
            if path.is_symlink() or (path.exists() and path.stat().st_nlink > 1):
                raise ValueError("Refusing to overwrite a linked file")
    tables = read_sources(source)
    payments = tables[PAY]
    rng = random.Random(seed)
    n = round(len(payments) * 0.10)
    if not n:
        raise ValueError("Too few payments for a delayed batch")

    # Reserve one complete payable order, then sample to the exact row target.
    positive = payments.payment_value.astype(float).gt(0)
    known = payments.order_id.isin(tables["orders"].order_id)
    sizes = payments.groupby("order_id").order_id.transform("size")
    candidates = payments.loc[positive & known & sizes.le(n), "order_id"]
    if candidates.empty:
        raise ValueError("No complete payable order fits the delayed batch")
    reserved = payments.order_id.eq(rng.choice(candidates.tolist()))
    indices = payments.index[reserved].tolist()
    indices.extend(rng.sample(payments.index[~reserved].tolist(), n - len(indices)))
    delayed = payments.loc[indices]
    tables[PAY] = payments.drop(indices)
    withheld = set(delayed.order_id) - set(tables[PAY].order_id)

    def copies(frame, count):
        return frame.iloc[rng.choices(range(len(frame)), k=count)].copy()

    valid = payments.loc[positive & known]
    early = valid.loc[valid.index.isin(tables[PAY].index)]
    replay = early.iloc[rng.sample(range(len(early)), round(n * .05))]
    orphans = copies(valid, round(n * .01))
    used = set(payments.order_id) | set(tables["orders"].order_id)
    ids = []
    while len(ids) < len(orphans):
        key = f"{rng.getrandbits(128):032x}"
        if key not in used:
            ids.append(key)
            used.add(key)
    orphans["order_id"] = ids

    invalid = round(n * .02)
    counts = [len(range(i, invalid, 4)) for i in range(4)]
    missing = copies(valid, counts[0]).assign(order_id="")
    zero = copies(valid, counts[1]).assign(payment_value="0.00")
    second = {
        "order_items": copies(tables["order_items"], counts[2]).assign(price="-1.00"),
        "orders": copies(tables["orders"], counts[3]).assign(order_purchase_timestamp="bad-date"),
        PAY: pd.concat([delayed, replay, orphans, missing, zero], ignore_index=True),
    }
    rows = {bid: write_batch(Path(batch_dir) / bid, bid, data)
            for bid, data in zip(BATCHES, (tables, second))}
    log("generated", seed=seed, rows=rows, delayed=n, duplicates=len(replay),
        orphans=len(orphans), invalid=invalid, withheld_orders=len(withheld),
        duration_seconds=time.monotonic() - start)
    return rows


def verified_files(folder, batch_id):
    doc = json.loads((folder / "manifest.json").read_bytes())
    if doc["schema_version"] != 1 or doc["batch_id"] != batch_id:
        raise ValueError("Unexpected manifest version or batch")
    files = doc["files"]
    if sorted(f["entity"] for f in files) != sorted(BATCHES[batch_id]):
        raise ValueError("Unexpected file list")
    for entry in files:
        name = filename(entry["entity"])
        if entry["path"] != name:
            raise ValueError("Unexpected manifest path")
        data = (folder / name).read_bytes()
        if hashlib.sha256(data).hexdigest() != entry["sha256"]:
            raise ValueError(f"Checksum mismatch for {name}")
        if len(pd.read_csv(BytesIO(data), dtype=str)) != entry["expected_rows"]:
            raise ValueError(f"Row count mismatch for {name}")
        yield entry, data


def upload_batch(batch_dir, batch_id, run_id=None, *, container=None):
    start = time.monotonic()
    run_id = run_id or f"run_{uuid.uuid4().hex}"
    if batch_id not in BATCHES or not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        raise ValueError("Invalid batch or run ID")
    payloads = list(verified_files(Path(batch_dir), batch_id))
    if container is None:
        from azure.identity import DefaultAzureCredential
        from azure.storage.blob import ContainerClient

        account = os.getenv("AZURE_STORAGE_ACCOUNT", "")
        if not re.fullmatch("[a-z0-9]{3,24}", account):
            raise ValueError("Set AZURE_STORAGE_ACCOUNT to the storage account name")
        container = ContainerClient(
            f"https://{account}.blob.core.windows.net",
            os.getenv("BRONZE_CONTAINER", "bronze"), credential=DefaultAzureCredential())
    prefix = f"{batch_id}/{run_id}/"
    files = []
    for entry, data in payloads:
        container.upload_blob(prefix + entry["path"], data, overwrite=False)
        files.append(entry)
        log("uploaded", batch_id=batch_id, run_id=run_id, **entry)
    body = json.dumps(manifest(batch_id, files, run_id)).encode()
    blob = container.upload_blob(prefix + "manifest.json", body, overwrite=False)
    log("complete", batch_id=batch_id, run_id=run_id, url=blob.url,
        rows=sum(f["expected_rows"] for f in files), duration_seconds=time.monotonic() - start)
    return blob.url
