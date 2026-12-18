"""ChronosLedger Service Bus queue trigger orchestration.

Receives Event Grid Microsoft.Storage.BlobCreated events for completed Bronze
manifest.json uploads, validates the event and batch files, serializes writers
with a cloud-backed ADLS Blob Lease lock, invokes Silver and Gold idempotently,
and emits structured JSON logs to Application Insights.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
import os
import random
import re
import threading
import time
from dataclasses import asdict, dataclass, is_dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable
from urllib.parse import urlparse

logger = logging.getLogger("chronosledger.orchestrator")

VALID_ENTITIES = frozenset({"orders", "order_items", "order_payments", "customers"})
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_ACCOUNT_RE = re.compile(r"^[a-z0-9]{3,24}$")


class PoisonMessageError(ValueError):
    """Raised when an event, manifest, or referenced Bronze file is permanently invalid."""


class PipelineLockTimeoutError(TimeoutError):
    """Raised when the distributed pipeline writer lock cannot be acquired in time."""


@dataclass(frozen=True)
class PipelineConfig:
    storage_account: str
    bronze_container: str = "bronze"
    silver_container: str = "silver"
    gold_container: str = "gold"
    quarantine_container: str = "quarantine"
    control_container: str = "control"
    lock_blob_name: str = "locks/pipeline.lock"
    lock_lease_seconds: int = 60
    lock_wait_seconds: int = 300
    max_delivery_count: int = 5

    @classmethod
    def from_env(cls) -> "PipelineConfig":
        account = os.getenv("AZURE_STORAGE_ACCOUNT", "").strip()
        if not _ACCOUNT_RE.fullmatch(account):
            raise ValueError("AZURE_STORAGE_ACCOUNT must be a valid 3-24 char lowercase storage account name")
        lease_sec = max(15, min(60, int(os.getenv("PIPELINE_LOCK_LEASE_SECONDS", "60"))))
        wait_sec = max(1, int(os.getenv("PIPELINE_LOCK_WAIT_SECONDS", "300")))
        max_delivery = max(1, int(os.getenv("SERVICEBUS_MAX_DELIVERY_COUNT", "5")))
        return cls(
            storage_account=account,
            bronze_container=os.getenv("BRONZE_CONTAINER", "bronze"),
            silver_container=os.getenv("SILVER_CONTAINER", "silver"),
            gold_container=os.getenv("GOLD_CONTAINER", "gold"),
            quarantine_container=os.getenv("QUARANTINE_CONTAINER", "quarantine"),
            control_container=os.getenv("CONTROL_CONTAINER", "control"),
            lock_blob_name=os.getenv("PIPELINE_LOCK_BLOB", "locks/pipeline.lock"),
            lock_lease_seconds=lease_sec,
            lock_wait_seconds=wait_sec,
            max_delivery_count=max_delivery,
        )


@dataclass(frozen=True)
class ManifestEvent:
    event_id: str
    event_type: str
    blob_url: str
    batch_id: str
    run_id: str
    manifest_blob_path: str


def log_event(level: int, event: str, **fields: Any) -> None:
    payload = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "event": event,
        **fields,
    }
    logger.log(level, json.dumps(payload, default=str))


def _json_safe(value: Any) -> Any:
    if is_dataclass(value):
        return _json_safe(asdict(value))
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


def _validate_manifest_url(blob_url: str, config: PipelineConfig) -> tuple[str, str, str]:
    parsed = urlparse(blob_url)
    expected_hosts = {
        f"{config.storage_account}.blob.core.windows.net",
        f"{config.storage_account}.dfs.core.windows.net",
    }
    if parsed.scheme != "https" or parsed.netloc.lower() not in expected_hosts:
        raise PoisonMessageError(f"Unexpected storage host or scheme in event URL: {blob_url}")

    parts = [p for p in parsed.path.split("/") if p != ""]
    if len(parts) != 4:
        raise PoisonMessageError(f"Unexpected Bronze manifest path structure: {parsed.path}")
    container, batch_id, run_id, filename = parts
    if container != config.bronze_container:
        raise PoisonMessageError(f"Event container '{container}' does not match '{config.bronze_container}'")
    if filename != "manifest.json":
        raise PoisonMessageError(f"Ignoring/rejecting non-manifest blob '{filename}' to prevent partial batch run")
    if not _SAFE_ID_RE.fullmatch(batch_id) or not _SAFE_ID_RE.fullmatch(run_id):
        raise PoisonMessageError(f"Invalid batch_id or run_id in manifest URL: {parsed.path}")
    return batch_id, run_id, f"{batch_id}/{run_id}/manifest.json"


def parse_event_grid_manifest_events(raw_body: bytes | str, config: PipelineConfig) -> list[ManifestEvent]:
    """Parse one or more Event Grid / CloudEvents BlobCreated notifications from a Service Bus body."""
    if isinstance(raw_body, bytes):
        try:
            text = raw_body.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PoisonMessageError("Message body is not valid UTF-8") from exc
    elif isinstance(raw_body, str):
        text = raw_body
    else:
        raise PoisonMessageError(f"Unsupported message body type: {type(raw_body).__name__}")

    try:
        decoded = json.loads(text)
    except json.JSONDecodeError as exc:
        raise PoisonMessageError("Malformed JSON in Service Bus message") from exc

    records = decoded if isinstance(decoded, list) else [decoded]
    if not records or not all(isinstance(item, dict) for item in records):
        raise PoisonMessageError("Event Grid payload must be a JSON object or non-empty array of objects")

    events: list[ManifestEvent] = []
    for item in records:
        event_type = item.get("eventType") or item.get("type") or ""
        if event_type != "Microsoft.Storage.BlobCreated":
            raise PoisonMessageError(f"Unsupported Event Grid event type: {event_type!r}")
        data = item.get("data")
        if not isinstance(data, dict) or not isinstance(data.get("url"), str) or not data["url"]:
            raise PoisonMessageError("Event Grid payload missing data.url")
        batch_id, run_id, manifest_blob_path = _validate_manifest_url(data["url"], config)
        events.append(
            ManifestEvent(
                event_id=str(item.get("id") or ""),
                event_type=event_type,
                blob_url=data["url"],
                batch_id=batch_id,
                run_id=run_id,
                manifest_blob_path=manifest_blob_path,
            )
        )
    return events


def _is_safe_relative_path(path: Any) -> bool:
    if not isinstance(path, str) or not path or path.startswith("/") or "\\" in path:
        return False
    segments = path.split("/")
    return all(
        seg not in ("", ".", "..") and not seg.startswith(".") and _SAFE_SEGMENT_RE.fullmatch(seg)
        for seg in segments
    )


def _download_blob_bytes(blob_service_client: Any, container: str, blob_path: str) -> bytes:
    blob_client = blob_service_client.get_blob_client(container, blob_path)
    return blob_client.download_blob().readall()


def _upload_json_blob(blob_service_client: Any, container: str, blob_path: str, payload: dict[str, Any]) -> None:
    body = json.dumps(_json_safe(payload), indent=2).encode("utf-8")
    blob_client = blob_service_client.get_blob_client(container, blob_path)
    blob_client.upload_blob(body, overwrite=True)


def _read_json_blob(blob_service_client: Any, container: str, blob_path: str) -> dict[str, Any] | None:
    blob_client = blob_service_client.get_blob_client(container, blob_path)
    try:
        raw = blob_client.download_blob().readall()
    except Exception as exc:
        if getattr(exc, "error_code", None) == "BlobNotFound" or exc.__class__.__name__ == "ResourceNotFoundError":
            return None
        raise
    return json.loads(raw.decode("utf-8"))


def validate_manifest_and_bronze_files(
    event: ManifestEvent,
    blob_service_client: Any,
    config: PipelineConfig,
) -> dict[str, Any]:
    """Validate manifest schema, checksums, and CSV row counts before Silver runs."""
    try:
        manifest_bytes = _download_blob_bytes(blob_service_client, config.bronze_container, event.manifest_blob_path)
    except Exception as exc:
        if getattr(exc, "error_code", None) == "BlobNotFound":
            raise PoisonMessageError(f"Manifest blob not found: {event.manifest_blob_path}") from exc
        raise

    try:
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PoisonMessageError(f"Malformed manifest JSON at {event.manifest_blob_path}") from exc

    if not isinstance(manifest, dict):
        raise PoisonMessageError("Manifest root must be a JSON object")
    if type(manifest.get("schema_version")) is not int or manifest.get("schema_version") != 1:
        raise PoisonMessageError(f"Unsupported manifest schema_version: {manifest.get('schema_version')!r}")
    if manifest.get("batch_id") != event.batch_id or manifest.get("run_id") != event.run_id:
        raise PoisonMessageError("Manifest batch_id/run_id does not match Bronze blob path")
    created_at = manifest.get("created_at")
    if not isinstance(created_at, str):
        raise PoisonMessageError("Manifest missing created_at timestamp")
    try:
        datetime.fromisoformat(created_at.replace("Z", "+00:00"))
    except ValueError as exc:
        raise PoisonMessageError("Manifest created_at is not valid ISO-8601") from exc

    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise PoisonMessageError("Manifest files must be a non-empty list")

    for entry in files:
        if not isinstance(entry, dict):
            raise PoisonMessageError("Manifest file entry must be an object")
        entity = entry.get("entity")
        rel_path = entry.get("path")
        expected_rows = entry.get("expected_rows")
        if entity not in VALID_ENTITIES:
            raise PoisonMessageError(f"Unsupported entity in manifest: {entity!r}")
        if not _is_safe_relative_path(rel_path):
            raise PoisonMessageError(f"Unsafe or invalid relative path in manifest: {rel_path!r}")
        if type(expected_rows) is not int or expected_rows < 0:
            raise PoisonMessageError(f"Invalid expected_rows in manifest for {rel_path}: {expected_rows!r}")

        blob_path = f"{event.batch_id}/{event.run_id}/{rel_path}"
        try:
            csv_bytes = _download_blob_bytes(blob_service_client, config.bronze_container, blob_path)
        except Exception as exc:
            if getattr(exc, "error_code", None) == "BlobNotFound":
                raise PoisonMessageError(f"Referenced Bronze file missing: {blob_path}") from exc
            raise

        expected_sha = entry.get("sha256")
        if expected_sha is not None:
            actual_sha = hashlib.sha256(csv_bytes).hexdigest()
            if actual_sha != expected_sha:
                raise PoisonMessageError(f"SHA-256 mismatch for {blob_path}")

        try:
            text = csv_bytes.decode("utf-8-sig")
            reader = csv.reader(io.StringIO(text, newline=""), strict=True)
            header = next(reader, None)
            if not header:
                raise PoisonMessageError(f"CSV file missing header: {blob_path}")
            actual_rows = sum(1 for _ in reader)
        except (UnicodeDecodeError, csv.Error) as exc:
            raise PoisonMessageError(f"Unparseable CSV file {blob_path}") from exc

        if actual_rows != expected_rows:
            raise PoisonMessageError(
                f"Row count mismatch for {blob_path}: expected {expected_rows}, got {actual_rows}"
            )

    return manifest


class BlobLeaseLock:
    """Cloud-backed mutual exclusion lock using Azure Blob Leases with background renewal."""

    def __init__(
        self,
        blob_service_client: Any,
        container: str,
        blob_name: str,
        lease_seconds: int = 60,
        wait_seconds: int = 300,
    ) -> None:
        self._blob_client = blob_service_client.get_blob_client(container, blob_name)
        self._lease_seconds = lease_seconds
        self._wait_seconds = wait_seconds
        self._lease: Any = None
        self._stop_event = threading.Event()
        self._renew_thread: threading.Thread | None = None

    def _ensure_lock_blob(self) -> None:
        try:
            self._blob_client.upload_blob(b"", overwrite=False)
        except Exception as exc:
            if getattr(exc, "error_code", None) != "BlobAlreadyExists" and exc.__class__.__name__ != "ResourceExistsError":
                raise

    def _renew_loop(self) -> None:
        interval = max(5.0, self._lease_seconds / 3.0)
        while not self._stop_event.wait(interval):
            if self._lease is None:
                break
            try:
                self._lease.renew()
            except Exception as exc:
                log_event(logging.WARNING, "pipeline_lock_renew_failed", error=type(exc).__name__, detail=str(exc))

    def __enter__(self) -> "BlobLeaseLock":
        self._ensure_lock_blob()
        deadline = time.monotonic() + self._wait_seconds
        attempt = 0
        while True:
            attempt += 1
            try:
                self._lease = self._blob_client.acquire_lease(lease_duration=self._lease_seconds)
                break
            except Exception as exc:
                code = getattr(exc, "error_code", None)
                if code not in ("LeaseAlreadyPresent", "LeaseIdMissing") and exc.__class__.__name__ != "ResourceExistsError":
                    raise
                if time.monotonic() >= deadline:
                    raise PipelineLockTimeoutError(
                        f"Timed out after {self._wait_seconds}s waiting for pipeline lock"
                    ) from exc
                sleep_for = min(10.0, 1.0 + 0.5 * attempt) + random.uniform(0.0, 0.5)
                time.sleep(sleep_for)

        self._stop_event.clear()
        self._renew_thread = threading.Thread(target=self._renew_loop, name="pipeline-lease-renewer", daemon=True)
        self._renew_thread.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._stop_event.set()
        if self._renew_thread is not None:
            self._renew_thread.join(timeout=5.0)
        if self._lease is not None:
            try:
                self._lease.release()
            except Exception as release_exc:
                log_event(
                    logging.WARNING,
                    "pipeline_lock_release_failed",
                    error=type(release_exc).__name__,
                    detail=str(release_exc),
                )
            finally:
                self._lease = None


def _default_blob_service_client(storage_account: str) -> Any:
    from azure.identity import DefaultAzureCredential
    from azure.storage.blob import BlobServiceClient

    return BlobServiceClient(
        f"https://{storage_account}.blob.core.windows.net",
        credential=DefaultAzureCredential(),
    )


def _resolve_pipeline_callables() -> tuple[Callable[..., Any], Callable[[Any], Any], Callable[..., Any]]:
    from gold import process_gold
    from silver import AzureStorage, process_silver

    return process_silver, AzureStorage, process_gold


def process_manifest_event(
    event: ManifestEvent,
    *,
    config: PipelineConfig,
    blob_service_client: Any,
    delivery_count: int = 1,
    silver_fn: Callable[..., Any] | None = None,
    silver_storage_cls: Callable[[Any], Any] | None = None,
    gold_fn: Callable[..., Any] | None = None,
    lock_factory: Callable[[Any, PipelineConfig], Any] | None = None,
) -> dict[str, Any]:
    """Validate and orchestrate Silver and Gold for a single Bronze manifest event."""
    start_mono = time.monotonic()
    started_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    audit_path = f"batch_audit/{event.batch_id}/{event.run_id}.json"

    if silver_fn is None or silver_storage_cls is None or gold_fn is None:
        default_silver, default_storage_cls, default_gold = _resolve_pipeline_callables()
        silver_fn = silver_fn or default_silver
        silver_storage_cls = silver_storage_cls or default_storage_cls
        gold_fn = gold_fn or default_gold

    if lock_factory is None:
        lock_factory = lambda client, cfg: BlobLeaseLock(
            client,
            cfg.control_container,
            cfg.lock_blob_name,
            lease_seconds=cfg.lock_lease_seconds,
            wait_seconds=cfg.lock_wait_seconds,
        )

    log_event(
        logging.INFO,
        "batch_received",
        batch_id=event.batch_id,
        run_id=event.run_id,
        event_id=event.event_id,
        manifest_url=event.blob_url,
        delivery_count=delivery_count,
    )

    lock_held = False
    try:
        manifest = validate_manifest_and_bronze_files(event, blob_service_client, config)
        with lock_factory(blob_service_client, config):
            lock_held = True
            existing_audit = _read_json_blob(blob_service_client, config.control_container, audit_path)
            if existing_audit and existing_audit.get("status") == "SUCCEEDED":
                log_event(
                    logging.INFO,
                    "batch_skipped_idempotent",
                    batch_id=event.batch_id,
                    run_id=event.run_id,
                    delivery_count=delivery_count,
                )
                return existing_audit

            running_audit = {
                "batch_id": event.batch_id,
                "run_id": event.run_id,
                "event_id": event.event_id,
                "manifest_url": event.blob_url,
                "status": "RUNNING",
                "delivery_count": delivery_count,
                "started_at": (existing_audit or {}).get("started_at", started_at),
                "last_attempt_at": started_at,
            }
            _upload_json_blob(blob_service_client, config.control_container, audit_path, running_audit)

            silver_storage = silver_storage_cls(blob_service_client)
            silver_result = silver_fn(manifest, silver_storage)
            silver_metrics = _json_safe(silver_result)

            running_audit["status"] = "SILVER_COMPLETED"
            running_audit["silver"] = silver_metrics
            _upload_json_blob(blob_service_client, config.control_container, audit_path, running_audit)

            gold_result = gold_fn(silver_result, blob_service_client)
            gold_metrics = _json_safe(gold_result)

            completed_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            duration_seconds = round(time.monotonic() - start_mono, 4)

            final_audit = {
                **running_audit,
                "status": "SUCCEEDED",
                "completed_at": completed_at,
                "duration_seconds": duration_seconds,
                "gold": gold_metrics,
                "failure": None,
            }
            _upload_json_blob(blob_service_client, config.control_container, audit_path, final_audit)

            log_event(
                logging.INFO,
                "batch_succeeded",
                batch_id=event.batch_id,
                run_id=event.run_id,
                status="SUCCEEDED",
                delivery_count=delivery_count,
                duration_seconds=duration_seconds,
                rows_received=silver_metrics.get("rows_received", 0),
                rows_inserted=silver_metrics.get("rows_inserted", 0),
                rows_updated=silver_metrics.get("rows_updated", 0),
                duplicates_removed=silver_metrics.get("duplicates_removed", 0),
                rows_quarantined=silver_metrics.get("rows_quarantined", 0),
                fact_rows=gold_metrics.get("fact_rows", 0),
                kpi_rows=gold_metrics.get("kpi_rows", 0),
                expected_total=gold_metrics.get("expected_total", "0"),
                paid_total=gold_metrics.get("paid_total", "0"),
            )
            return final_audit
    except Exception as exc:
        ended_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        duration_seconds = round(time.monotonic() - start_mono, 4)
        terminal = delivery_count >= config.max_delivery_count
        failure_status = "DEAD_LETTERED" if terminal else "FAILED"
        if lock_held:
            failure_record = {
                "batch_id": event.batch_id,
                "run_id": event.run_id,
                "event_id": event.event_id,
                "manifest_url": event.blob_url,
                "status": failure_status,
                "delivery_count": delivery_count,
                "started_at": started_at,
                "ended_at": ended_at,
                "duration_seconds": duration_seconds,
                "failure": {
                    "error_type": type(exc).__name__,
                    "detail": str(exc),
                    "routed_to_dlq_expected": terminal,
                },
            }
            try:
                _upload_json_blob(blob_service_client, config.control_container, audit_path, failure_record)
            except Exception as audit_exc:
                log_event(
                    logging.WARNING,
                    "audit_write_failed",
                    batch_id=event.batch_id,
                    run_id=event.run_id,
                    error=type(audit_exc).__name__,
                    detail=str(audit_exc),
                )

        log_event(
            logging.ERROR,
            "batch_failed",
            batch_id=event.batch_id,
            run_id=event.run_id,
            status=failure_status,
            delivery_count=delivery_count,
            duration_seconds=duration_seconds,
            error_type=type(exc).__name__,
            detail=str(exc),
        )
        raise


def process_service_bus_message(
    raw_body: bytes | str,
    *,
    message_id: str | None = None,
    delivery_count: int = 1,
    config: PipelineConfig | None = None,
    blob_service_client: Any = None,
    silver_fn: Callable[..., Any] | None = None,
    silver_storage_cls: Callable[[Any], Any] | None = None,
    gold_fn: Callable[..., Any] | None = None,
    lock_factory: Callable[[Any, PipelineConfig], Any] | None = None,
) -> list[dict[str, Any]]:
    """Entry point invoked by the Service Bus trigger for one queue message."""
    cfg = config or PipelineConfig.from_env()
    try:
        events = parse_event_grid_manifest_events(raw_body, cfg)
    except PoisonMessageError as exc:
        log_event(
            logging.ERROR,
            "poison_message_rejected",
            message_id=message_id,
            delivery_count=delivery_count,
            error_type=type(exc).__name__,
            detail=str(exc),
        )
        raise

    client = blob_service_client or _default_blob_service_client(cfg.storage_account)
    results = []
    for event in events:
        results.append(
            process_manifest_event(
                event,
                config=cfg,
                blob_service_client=client,
                delivery_count=delivery_count,
                silver_fn=silver_fn,
                silver_storage_cls=silver_storage_cls,
                gold_fn=gold_fn,
                lock_factory=lock_factory,
            )
        )
    return results
