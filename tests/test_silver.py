import csv
import io
import json

import pyarrow.parquet as pq
import pytest

from silver import LocalStorage, process_silver
from silver.core import FIELDS

DATE = "2018-02-01 12:00:00"
ORDER = ["o", "c", "shipped", DATE, "", "", "", DATE]
PAY = ["o", "1", "card", "1", "12.34"]
ITEM = ["o", "1", "p", "s", DATE, "10", "2.34"]
CUSTOMER = ["c", "u", "00123", "city", "SP"]


@pytest.fixture
def lake(tmp_path):
    return LocalStorage(tmp_path)


def batch(lake, number, rows, run="one"):
    root = f"bronze/{number}/{run}"
    files = []
    for entity, records in rows.items():
        path = entity + ".csv"
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(FIELDS[entity])
        writer.writerows(records)
        lake.write(root + "/" + path, buf.getvalue().encode())
        files.append(dict(entity=entity, path=path, expected_rows=len(records)))
    manifest = dict(batch_id=number, run_id=run, created_at="2026-01-01T00:00:00Z",
                    schema_version=1, files=files)
    lake.write(root + "/manifest.json", json.dumps(manifest).encode())
    return root + "/manifest.json"


def read(lake, prefix):
    return [row for path in lake.list(prefix) for row in
            pq.read_table(io.BytesIO(lake.read(path))).to_pylist()]


def test_duplicates_and_replay(lake):
    rows = {k: [r, r] for k, r in zip(FIELDS, [ORDER, ITEM, PAY, CUSTOMER])}
    rows["order_items"].append(["o", "2", *ITEM[2:]])
    rows["order_payments"].append(["o", "2", *PAY[2:]])
    path = batch(lake, "b1", rows)
    first = process_silver(path, lake)
    assert first["rows_inserted"] == 6
    assert first["duplicates_removed"] == 4
    assert first["affected_partitions"] == [[2018, 2]]
    assert process_silver(path, lake) == first
    replay = process_silver(batch(lake, "b1", rows, "two"), lake)
    assert replay["duplicates_removed"] == 10
    assert replay["affected_order_ids"] == replay["affected_partitions"] == []
    assert len(read(lake, "silver")) == 6
    assert read(lake, "silver/customers")[0]["customer_zip_code_prefix"] == "00123"


def test_invalid_and_quarantine_replay(lake):
    rows = {"orders": [ORDER, [*ORDER[:6], "broken", DATE], [*ORDER[:3], "", *ORDER[4:]]],
            "order_items": [[*ITEM[:5], "-1", "0"], [*ITEM[:6], "-1"], ["o", "", *ITEM[2:]]],
            "order_payments": [[*PAY[:4], v] for v in ("0", "-2", "nan", "0.123")],
            "customers": [[" ", *CUSTOMER[1:]]]}
    for run in ("one", "two"):
        result = process_silver(batch(lake, "b", rows, run), lake)
        assert result["rows_quarantined"] == 10
    bad = read(lake, "quarantine")
    assert len(bad) == 10
    assert all(r["source_file"] and r["batch_id"] == "b" for r in bad)
    assert {"NEGATIVE_PRICE", "NEGATIVE_FREIGHT_VALUE", "INVALID_ORDER_DELIVERED_CUSTOMER_DATE",
            "NONPOSITIVE_PAYMENT_VALUE", "MISSING_ORDER_ITEM_ID"} <= {r["error_reason"] for r in bad}
    assert read(lake, "silver/orders")[0]["order_delivered_customer_date"] is None


def test_late_payment_and_orphan_resolution(lake):
    process_silver(batch(lake, "a", {"orders": [ORDER]}), lake)
    result = process_silver(batch(lake, "b", {"order_payments": [PAY, ["x", *PAY[1:]]]}), lake)
    assert result["affected_order_ids"] == ["o", "x"]
    assert result["rows_quarantined"] == 0
    prefix = "silver/order_payments"
    unknown = prefix + "/year=0000/month=00"
    assert read(lake, unknown)[0]["order_purchase_timestamp"] is None
    assert read(lake, prefix + "/year=2018/month=02")[0]["order_purchase_timestamp"].month == 2
    result = process_silver(batch(lake, "c", {"orders": [["x", *ORDER[1:]]]}), lake)
    assert result["affected_partitions"] == [[0, 0], [2018, 2]]
    assert not lake.list(unknown)
    assert len(read(lake, prefix)) == 2


def test_update_moves_partitions(lake):
    process_silver(batch(lake, "a", {"orders": [ORDER], "order_items": [ITEM]}), lake)
    updated = [*ORDER[:3], DATE.replace("02-", "03-"), *ORDER[4:]]
    result = process_silver(batch(lake, "b", {"orders": [updated]}), lake)
    assert result["rows_updated"] == 1
    assert result["affected_partitions"] == [[2018, 2], [2018, 3]]
    assert len(read(lake, "silver")) == 2


def test_interrupted_publish(lake, monkeypatch):
    path = batch(lake, "a", {"orders": [ORDER], "order_payments": [PAY]})
    write = lake.write

    def fail(name, data):
        if name.startswith("silver/order_payments/"):
            raise IOError("interrupted")
        write(name, data)

    with monkeypatch.context() as patch:
        patch.setattr(lake, "write", fail)
        with pytest.raises(IOError):
            process_silver(path, lake)
    resumed = process_silver(path, lake)
    assert resumed["rows_inserted"] == 2
    assert resumed["affected_order_ids"] == ["o"]
    assert len(read(lake, "silver")) == 2


def test_manifest_failure(lake):
    manifest = json.loads(lake.read(batch(lake, "b", {"orders": [ORDER]})))
    manifest["files"][0]["expected_rows"] = 2
    with pytest.raises(ValueError, match="count"):
        process_silver(manifest, lake)
    assert not lake.list("silver")


def test_azure_adapter_offline(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock
    from silver import AzureStorage

    monkeypatch.setenv("SILVER_CONTAINER", "clean")
    client = Mock()
    container = client.get_container_client.return_value
    container.list_blobs.return_value = [SimpleNamespace(name="orders/data.parquet")]
    container.download_blob.return_value.readall.return_value = b"data"
    adapter = AzureStorage(client)
    path = "silver/orders/data.parquet"
    adapter.write(path, b"data")
    client.get_container_client.assert_called_with("clean")
    container.upload_blob.assert_called_once_with("orders/data.parquet", b"data", overwrite=True)
    assert adapter.list("silver/orders") == [path]
    assert adapter.read(path) == b"data"
    adapter.delete(path)
    container.delete_blob.assert_called_once_with("orders/data.parquet")


def test_payment_before_any_orders(lake):
    result = process_silver(batch(lake, "a", {"order_payments": [PAY]}), lake)
    assert result["affected_partitions"] == [[0, 0]]
    assert result["affected_order_ids"] == ["o"]
    assert read(lake, "silver/order_payments")[0]["order_purchase_timestamp"] is None
