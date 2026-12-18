from decimal import Decimal as D
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from gold import LocalLake, monthly_kpis, process_gold, reconcile
from gold.pipeline import FACT_TABLE, KPI_TABLE
from gold.reconciliation import FACT, KPI


@pytest.fixture
def silver():
    orders = pd.DataFrame({
        "order_id": ["a", "b", "c"], "customer_id": ["1", "2", "3"],
        "order_status": ["delivered", "shipped", "delivered"],
        "order_purchase_timestamp": pd.Timestamp("2018-01-01"),
        "order_approved_at": pd.Timestamp("2018-01-02"),
        "order_delivered_carrier_date": pd.Timestamp("2018-01-03"),
        "order_delivered_customer_date": pd.to_datetime(["2018-01-12", None, "2018-01-08"]),
        "order_estimated_delivery_date": pd.Timestamp("2018-01-10"),
    })
    customers = pd.DataFrame({
        "customer_id": ["1", "2", "3"], "customer_unique_id": ["x", "x", "y"],
        "customer_state": "SP", "customer_city": "São Paulo", "customer_zip_code_prefix": "01000",
    })
    items = pd.DataFrame({
        "order_id": ["a", "a", "b", "c"], "order_item_id": [1, 2, 1, 1],
        "price": list(map(D, ["5.00", "3.00", "6.00", "4.00"])), "freight_value": D("1.00"),
        "seller_id": "s", "product_id": "p", "shipping_limit_date": pd.Timestamp("2018-01-04"),
    })
    payments = pd.DataFrame({
        "order_id": ["a", "a", "c", "b", "orphan"], "payment_sequential": [1, 2, 1, 1, 1],
        "payment_value": list(map(D, ["6.00", "3.99", "5.02", "7.00", "9.00"])),
        "payment_type": "credit_card", "payment_installments": 1,
    })
    return dict(orders=orders, customers=customers, order_items=items, order_payments=payments)


def test_grain_tolerance_and_orphan(silver):
    facts = reconcile(**silver, batch_id="b").set_index("order_id", verify_integrity=True)
    assert set(facts.index) == {"a", "b", "c", "orphan"}
    assert facts.loc["a", "expected_total"] == D("10")
    assert facts.loc["a", "paid_total"] == D("9.99")
    assert facts.loc["a", "reconciliation_status"] == "MATCHED"
    assert facts.loc["c", "reconciliation_status"] == "AMOUNT_MISMATCH"
    assert facts.loc["c", "amount_difference"] == D("-0.02")
    assert facts.loc["orphan", "reconciliation_status"] == "ORPHAN_PAYMENT"
    assert facts.loc["orphan", "paid_total"] == 9
    assert facts.loc["orphan", "purchase_year"] == 0


def test_sla_and_rates(silver):
    facts = reconcile(**silver, batch_id="b")
    kpi = monthly_kpis(facts).iloc[0]
    assert (kpi.total_orders, kpi.unique_customers) == (3, 2)
    assert (kpi.total_expected_total, kpi.total_paid_total) == (22, D("22.01"))
    assert (kpi.mismatch_rate_pct, kpi.late_delivery_rate_pct) == (D("33.3333"), 50)
    indexed = facts.set_index("order_id")
    assert indexed.loc["a", "delivery_delay_days"] == 2
    assert indexed.loc["c", "delivery_delay_days"] == 0
    assert indexed.loc["b", ["is_late_delivery", "delivery_delay_days"]].isna().all()
    assert pd.isna(monthly_kpis(facts[facts.order_id == "b"]).iloc[0].late_delivery_rate_pct)


def test_zero_and_missing(silver):
    silver["order_items"] = silver["order_items"].iloc[:0]
    silver["order_payments"] = silver["order_payments"].iloc[:0]
    silver["orders"]["order_estimated_delivery_date"] = pd.NaT
    facts = reconcile(**silver, batch_id="one")
    assert facts.reconciliation_status.eq("UNPAID_PENDING").all()
    assert facts.is_late_delivery.isna().all() and facts.delivery_delay_days.isna().all()


def snapshot(lake, entity, frame, month="2018/month=01"):
    buf = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), buf)
    lake.replace(f"silver/{entity}/year={month}/data.parquet", buf.getvalue().to_pybytes())


def output(lake, table, month="2018/purchase_month=01"):
    data = lake.read(f"gold/{table}/purchase_year={month}/data.parquet")
    result = pq.read_table(pa.BufferReader(data))
    assert result.schema.equals(FACT if table == FACT_TABLE else KPI)
    return result.to_pandas()


def test_delay_retry_and_replay(silver, tmp_path, monkeypatch):
    lake = LocalLake(tmp_path)
    payments = silver.pop("order_payments")
    for entity, frame in silver.items():
        snapshot(lake, entity, frame)
    snapshot(lake, "order_payments", payments.iloc[[0, 2]])
    first = SimpleNamespace(batch_id="one", run_id="1", affected_order_ids=["a", "b", "c"],
                            affected_partitions=[(2018, 1)])
    assert process_gold(first, lake).counts["UNPAID_PENDING"] == 1
    snapshot(lake, "order_payments", payments.iloc[[0, 1, 2, 3, 1]])
    snapshot(lake, "order_payments", payments.iloc[[4]], "0000/month=00")
    second = dict(batch_id="two", run_id="2", affected_order_ids=["a", "b", "orphan"],
                  affected_partitions=[(2018, 1), (0, 0)])
    replace = lake.replace

    def fail_kpi(path, data):
        if KPI_TABLE in path:
            raise IOError("interrupted")
        replace(path, data)

    with monkeypatch.context() as patch:
        patch.setattr(lake, "replace", fail_kpi)
        with pytest.raises(IOError, match="interrupted"):
            process_gold(second, lake)
    for run in ("2", "3"):
        second["run_id"] = run
        audit = process_gold(second, lake)
        assert (audit.fact_rows, audit.kpi_rows, audit.expected_total, audit.paid_total) == (
            4, 1, 22, D("31.01"))
        facts = output(lake, FACT_TABLE).set_index("order_id", verify_integrity=True)
        assert facts.loc["b", "reconciliation_status"] == "MATCHED"
        assert facts.loc["a", "paid_total"] == D("9.99")
        assert facts.loc["c", "last_updated_batch"] == "one"
        assert output(lake, KPI_TABLE).iloc[0].total_paid_total == D("22.01")
        assert output(lake, FACT_TABLE, "0000/purchase_month=00").order_id.tolist() == ["orphan"]


def test_orphan_moves_when_order_arrives(silver, tmp_path):
    lake = LocalLake(tmp_path)
    payment = silver["order_payments"].iloc[[3]]
    snapshot(lake, "order_payments", payment, "0000/month=00")
    event = dict(batch_id="one", run_id="1", affected_order_ids=["b"],
                 affected_partitions=[(0, 0)])
    assert process_gold(event, lake).counts["ORPHAN_PAYMENT"] == 1
    snapshot(lake, "order_payments", payment.iloc[:0], "0000/month=00")
    for entity, frame in silver.items():
        if entity == "customers":
            frame = frame[frame.customer_id == "2"]
        else:
            frame = frame[frame.order_id == "b"]
        snapshot(lake, entity, frame)
    event.update(batch_id="two", run_id="2", affected_partitions=[(0, 0), (2018, 1)])
    audit = process_gold(event, lake)
    assert audit.fact_rows == audit.counts["MATCHED"] == 1
    assert output(lake, FACT_TABLE, "0000/purchase_month=00").empty
    assert output(lake, FACT_TABLE).order_id.tolist() == ["b"]


def test_same_day_and_zero_expected_with_payment(silver):
    silver["orders"].loc[0, "order_delivered_customer_date"] = pd.Timestamp("2018-01-10 01:00")
    silver["order_items"] = silver["order_items"].iloc[:0]
    facts = reconcile(**silver, batch_id="one").set_index("order_id")
    assert facts.loc["a", "is_late_delivery"]
    assert facts.loc["a", "delivery_delay_days"] == 0
    assert facts.loc["a", "reconciliation_status"] == "AMOUNT_MISMATCH"
