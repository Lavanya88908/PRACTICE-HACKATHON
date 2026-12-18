"""Unit and contract tests for ChronosLedger Function App orchestration."""

from __future__ import annotations

import hashlib
import json
import logging
import sys
import threading
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from function_app.orchestrator import (
    BlobLeaseLock,
    PipelineConfig,
    PipelineLockTimeoutError,
    PoisonMessageError,
    process_service_bus_message,
)


class FakeBlobNotFoundError(Exception):
    error_code = "BlobNotFound"


class FakeResourceExistsError(Exception):
    def __init__(self, error_code: str = "BlobAlreadyExists") -> None:
        super().__init__(error_code)
        self.error_code = error_code


class FakeDownloader:
    def __init__(self, data: bytes) -> None:
        self._data = data

    def readall(self) -> bytes:
        return self._data


class FakeLease:
    def __init__(self, store: "FakeBlobServiceClient", key: tuple[str, str]) -> None:
        self._store = store
        self._key = key
        self.renew_calls = 0
        self.released = False

    def renew(self) -> None:
        self.renew_calls += 1

    def release(self) -> None:
        self.released = True
        with self._store._lock:
            self._store._leases.pop(self._key, None)


class FakeBlobClient:
    def __init__(self, store: "FakeBlobServiceClient", container: str, blob_path: str) -> None:
        self._store = store
        self._container = container
        self._blob_path = blob_path
        self._key = (container, blob_path)

    def download_blob(self) -> FakeDownloader:
        with self._store._lock:
            data = self._store._blobs.get(self._key)
        if data is None:
            raise FakeBlobNotFoundError(f"Blob not found: {self._container}/{self._blob_path}")
        return FakeDownloader(data)

    def upload_blob(self, data: bytes | str, overwrite: bool = False) -> None:
        raw = data.encode("utf-8") if isinstance(data, str) else data
        with self._store._lock:
            if not overwrite and self._key in self._store._blobs:
                raise FakeResourceExistsError("BlobAlreadyExists")
            self._store._blobs[self._key] = raw

    def acquire_lease(self, lease_duration: int = 60) -> FakeLease:
        with self._store._lock:
            if self._key in self._store._leases:
                raise FakeResourceExistsError("LeaseAlreadyPresent")
            lease = FakeLease(self._store, self._key)
            self._store._leases[self._key] = lease
            return lease


class FakeBlobServiceClient:
    def __init__(self) -> None:
        self._blobs: dict[tuple[str, str], bytes] = {}
        self._leases: dict[tuple[str, str], FakeLease] = {}
        self._lock = threading.Lock()

    def get_blob_client(self, container: str, blob_path: str) -> FakeBlobClient:
        return FakeBlobClient(self, container, blob_path)

    def put(self, container: str, blob_path: str, data: bytes | str) -> None:
        raw = data.encode("utf-8") if isinstance(data, str) else data
        with self._store_lock() if False else self._lock:
            self._blobs[(container, blob_path)] = raw

    def get_json(self, container: str, blob_path: str) -> dict[str, Any]:
        with self._lock:
            raw = self._blobs[(container, blob_path)]
        return json.loads(raw.decode("utf-8"))


class FakeSilverStorage:
    def __init__(self, client: Any) -> None:
        self.client = client


@dataclass
class FakeGoldResult:
    batch_id: str
    run_id: str
    fact_rows: int
    kpi_rows: int
    counts: dict[str, int]
    expected_total: Decimal
    paid_total: Decimal
    affected_partitions: list[tuple[int, int]]


def _config() -> PipelineConfig:
    return PipelineConfig(
        storage_account="chronoslaketest",
        lock_lease_seconds=15,
        lock_wait_seconds=2,
        max_delivery_count=5,
    )


def _event_grid_payload(
    *,
    account: str = "chronoslaketest",
    container: str = "bronze",
    batch_id: str = "batch_001",
    run_id: str = "run_001",
    filename: str = "manifest.json",
    event_type: str = "Microsoft.Storage.BlobCreated",
    as_list: bool = True,
) -> bytes:
    event = {
        "id": "evt-123",
        "eventType": event_type,
        "subject": f"/blobServices/default/containers/{container}/blobs/{batch_id}/{run_id}/{filename}",
        "data": {
            "api": "PutBlob",
            "url": f"https://{account}.blob.core.windows.net/{container}/{batch_id}/{run_id}/{filename}",
        },
    }
    return json.dumps([event] if as_list else event).encode("utf-8")


def _seed_valid_batch(
    store: FakeBlobServiceClient,
    *,
    batch_id: str = "batch_001",
    run_id: str = "run_001",
    expected_rows: int = 2,
    tamper_sha: bool = False,
) -> dict[str, Any]:
    csv_bytes = (
        "order_id,payment_sequential,payment_type,payment_installments,payment_value\n"
        "ord_1,1,credit_card,1,10.50\n"
        "ord_2,1,boleto,1,20.00\n"
    ).encode("utf-8")
    csv_path = f"{batch_id}/{run_id}/olist_order_payments_dataset.csv"
    store.put("bronze", csv_path, csv_bytes)

    sha = hashlib.sha256(csv_bytes).hexdigest()
    if tamper_sha:
        sha = "0" * 64

    manifest = {
        "schema_version": 1,
        "batch_id": batch_id,
        "run_id": run_id,
        "created_at": "2026-12-18T09:00:00Z",
        "files": [
            {
                "entity": "order_payments",
                "path": "olist_order_payments_dataset.csv",
                "expected_rows": expected_rows,
                "sha256": sha,
            }
        ],
    }
    store.put("bronze", f"{batch_id}/{run_id}/manifest.json", json.dumps(manifest))
    return manifest


def test_orchestrator_runs_silver_gold_and_writes_audit(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="chronosledger.orchestrator")
    store = FakeBlobServiceClient()
    _seed_valid_batch(store)
    calls: list[str] = []

    def fake_silver(manifest: dict[str, Any], storage: Any) -> dict[str, Any]:
        calls.append("silver")
        assert isinstance(storage, FakeSilverStorage)
        assert manifest["batch_id"] == "batch_001"
        return {
            "batch_id": "batch_001",
            "run_id": "run_001",
            "affected_order_ids": ["ord_1", "ord_2"],
            "affected_partitions": [[2018, 1]],
            "silver_paths": {"order_payments": ["silver/order_payments/year=2018/month=01/data.parquet"]},
            "rows_received": 2,
            "rows_inserted": 2,
            "rows_updated": 0,
            "duplicates_removed": 0,
            "rows_quarantined": 1,
        }

    def fake_gold(silver_result: dict[str, Any], client: Any) -> FakeGoldResult:
        calls.append("gold")
        assert client is store
        assert silver_result["affected_order_ids"] == ["ord_1", "ord_2"]
        return FakeGoldResult(
            batch_id="batch_001",
            run_id="run_001",
            fact_rows=2,
            kpi_rows=1,
            counts={"MATCHED": 2, "UNPAID_PENDING": 0, "ORPHAN_PAYMENT": 0, "AMOUNT_MISMATCH": 0},
            expected_total=Decimal("30.50"),
            paid_total=Decimal("30.50"),
            affected_partitions=[(2018, 1)],
        )

    results = process_service_bus_message(
        _event_grid_payload(),
        message_id="msg-1",
        delivery_count=1,
        config=_config(),
        blob_service_client=store,
        silver_fn=fake_silver,
        silver_storage_cls=FakeSilverStorage,
        gold_fn=fake_gold,
    )

    assert calls == ["silver", "gold"]
    assert len(results) == 1
    audit = store.get_json("control", "batch_audit/batch_001/run_001.json")
    assert audit["status"] == "SUCCEEDED"
    assert audit["gold"]["expected_total"] == "30.50"
    assert audit["silver"]["rows_quarantined"] == 1
    assert store._leases == {}
    assert any('"event": "batch_succeeded"' in rec.message for rec in caplog.records)


def test_idempotent_skip_on_duplicate_event() -> None:
    store = FakeBlobServiceClient()
    _seed_valid_batch(store)
    counter = {"silver": 0, "gold": 0}

    def fake_silver(manifest: dict[str, Any], storage: Any) -> dict[str, Any]:
        counter["silver"] += 1
        return {
            "batch_id": manifest["batch_id"],
            "run_id": manifest["run_id"],
            "affected_order_ids": ["ord_1"],
            "affected_partitions": [[2018, 1]],
            "rows_received": 2,
            "rows_inserted": 2,
            "rows_updated": 0,
            "duplicates_removed": 0,
            "rows_quarantined": 0,
        }

    def fake_gold(silver_result: dict[str, Any], client: Any) -> FakeGoldResult:
        counter["gold"] += 1
        return FakeGoldResult(
            batch_id=silver_result["batch_id"],
            run_id=silver_result["run_id"],
            fact_rows=1,
            kpi_rows=1,
            counts={"MATCHED": 1},
            expected_total=Decimal("10.50"),
            paid_total=Decimal("10.50"),
            affected_partitions=[(2018, 1)],
        )

    payload = _event_grid_payload(as_list=False)
    process_service_bus_message(
        payload,
        config=_config(),
        blob_service_client=store,
        silver_fn=fake_silver,
        silver_storage_cls=FakeSilverStorage,
        gold_fn=fake_gold,
    )
    # Re-deliver identical event
    second = process_service_bus_message(
        payload,
        delivery_count=2,
        config=_config(),
        blob_service_client=store,
        silver_fn=fake_silver,
        silver_storage_cls=FakeSilverStorage,
        gold_fn=fake_gold,
    )

    assert counter == {"silver": 1, "gold": 1}
    assert second[0]["status"] == "SUCCEEDED"


def test_retry_after_gold_failure_resumes_and_succeeds() -> None:
    store = FakeBlobServiceClient()
    _seed_valid_batch(store)
    attempts = {"gold": 0}

    def fake_silver(manifest: dict[str, Any], storage: Any) -> dict[str, Any]:
        return {
            "batch_id": manifest["batch_id"],
            "run_id": manifest["run_id"],
            "affected_order_ids": ["ord_1"],
            "affected_partitions": [[2018, 1]],
        }

    def flaky_gold(silver_result: dict[str, Any], client: Any) -> FakeGoldResult:
        attempts["gold"] += 1
        if attempts["gold"] == 1:
            raise RuntimeError("Transient storage blip during Gold write")
        return FakeGoldResult(
            batch_id="batch_001",
            run_id="run_001",
            fact_rows=1,
            kpi_rows=1,
            counts={"MATCHED": 1},
            expected_total=Decimal("10.50"),
            paid_total=Decimal("10.50"),
            affected_partitions=[(2018, 1)],
        )

    payload = _event_grid_payload()
    with pytest.raises(RuntimeError, match="Transient storage blip"):
        process_service_bus_message(
            payload,
            delivery_count=1,
            config=_config(),
            blob_service_client=store,
            silver_fn=fake_silver,
            silver_storage_cls=FakeSilverStorage,
            gold_fn=flaky_gold,
        )

    failed_audit = store.get_json("control", "batch_audit/batch_001/run_001.json")
    assert failed_audit["status"] == "FAILED"
    assert failed_audit["failure"]["routed_to_dlq_expected"] is False

    # Retry succeeds
    process_service_bus_message(
        payload,
        delivery_count=2,
        config=_config(),
        blob_service_client=store,
        silver_fn=fake_silver,
        silver_storage_cls=FakeSilverStorage,
        gold_fn=flaky_gold,
    )
    succeeded_audit = store.get_json("control", "batch_audit/batch_001/run_001.json")
    assert succeeded_audit["status"] == "SUCCEEDED"


@pytest.mark.parametrize(
    "bad_payload",
    [
        b"not-json",
        b"[]",
        _event_grid_payload(event_type="Microsoft.Storage.BlobDeleted"),
        _event_grid_payload(filename="olist_orders_dataset.csv"),
        _event_grid_payload(account="otheraccount"),
        _event_grid_payload(container="silver"),
    ],
)
def test_poison_event_payloads_rejected_for_dlq(bad_payload: bytes) -> None:
    store = FakeBlobServiceClient()
    with pytest.raises(PoisonMessageError):
        process_service_bus_message(
            bad_payload,
            delivery_count=5,
            config=_config(),
            blob_service_client=store,
            silver_fn=lambda *_: None,
            silver_storage_cls=FakeSilverStorage,
            gold_fn=lambda *_: None,
        )


def test_malformed_manifest_and_row_count_mismatch_raise_poison_error() -> None:
    store = FakeBlobServiceClient()
    _seed_valid_batch(store, expected_rows=99)
    with pytest.raises(PoisonMessageError, match="Row count mismatch"):
        process_service_bus_message(
            _event_grid_payload(),
            delivery_count=5,
            config=_config(),
            blob_service_client=store,
            silver_fn=lambda *_: None,
            silver_storage_cls=FakeSilverStorage,
            gold_fn=lambda *_: None,
        )

    store2 = FakeBlobServiceClient()
    _seed_valid_batch(store2, tamper_sha=True)
    with pytest.raises(PoisonMessageError, match="SHA-256 mismatch"):
        process_service_bus_message(
            _event_grid_payload(),
            delivery_count=5,
            config=_config(),
            blob_service_client=store2,
            silver_fn=lambda *_: None,
            silver_storage_cls=FakeSilverStorage,
            gold_fn=lambda *_: None,
        )

    store3 = FakeBlobServiceClient()
    bad_manifest = {
        "schema_version": 1,
        "batch_id": "batch_001",
        "run_id": "run_001",
        "created_at": "2026-12-18T09:00:00Z",
        "files": [{"entity": "orders", "path": "../escape.csv", "expected_rows": 1}],
    }
    store3.put("bronze", "batch_001/run_001/manifest.json", json.dumps(bad_manifest))
    with pytest.raises(PoisonMessageError, match="Unsafe or invalid relative path"):
        process_service_bus_message(
            _event_grid_payload(),
            delivery_count=5,
            config=_config(),
            blob_service_client=store3,
            silver_fn=lambda *_: None,
            silver_storage_cls=FakeSilverStorage,
            gold_fn=lambda *_: None,
        )


def test_blob_lease_lock_serializes_and_times_out_without_clobbering_audit() -> None:
    store = FakeBlobServiceClient()
    _seed_valid_batch(store)
    store.put(
        "control",
        "batch_audit/batch_001/run_001.json",
        json.dumps({"batch_id": "batch_001", "run_id": "run_001", "status": "SUCCEEDED"}),
    )

    # Pre-acquire lease to simulate another worker holding the pipeline lock
    lock_blob = store.get_blob_client("control", "locks/pipeline.lock")
    lock_blob.upload_blob(b"", overwrite=False)
    held_lease = lock_blob.acquire_lease(lease_duration=60)

    cfg = PipelineConfig(storage_account="chronoslaketest", lock_lease_seconds=15, lock_wait_seconds=1)
    with pytest.raises(PipelineLockTimeoutError):
        process_service_bus_message(
            _event_grid_payload(),
            config=cfg,
            blob_service_client=store,
            silver_fn=lambda *_: None,
            silver_storage_cls=FakeSilverStorage,
            gold_fn=lambda *_: None,
        )

    # Existing SUCCEEDED audit must remain untouched
    assert store.get_json("control", "batch_audit/batch_001/run_001.json")["status"] == "SUCCEEDED"

    # Now verify waiting worker succeeds once lease is released
    def release_soon() -> None:
        time.sleep(0.2)
        held_lease.release()

    t = threading.Thread(target=release_soon)
    t.start()
    with BlobLeaseLock(store, "control", "locks/pipeline.lock", lease_seconds=15, wait_seconds=5):
        assert ("control", "locks/pipeline.lock") in store._leases
    t.join()
    assert store._leases == {}


def test_config_files_and_bicep_present_without_secrets() -> None:
    host_cfg = json.loads((ROOT / "function_app/host.json").read_text(encoding="utf-8"))
    assert host_cfg["extensions"]["serviceBus"]["maxConcurrentCalls"] == 1
    assert host_cfg["extensions"]["serviceBus"]["autoCompleteMessages"] is True

    example_settings = json.loads((ROOT / "function_app/local.settings.json.example").read_text(encoding="utf-8"))
    assert "SERVICEBUS_CONNECTION__fullyQualifiedNamespace" in example_settings["Values"]

    main_bicep = (ROOT / "infra/main.bicep").read_text(encoding="utf-8")
    assert "sqlAdministratorLoginPassword" in main_bicep
    assert "bronzeColdTierDays int = 30" in main_bicep


def test_azure_function_v2_trigger_registers() -> None:
    from function_app import function_app as fa_module

    builders = fa_module.app._function_builders
    names = [b._function.get_function_name() for b in builders]
    assert "chronos_process_batch" in names

