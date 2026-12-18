"""Gold calculations on typed Silver frames. Money stays Decimal throughout."""
from decimal import Decimal, ROUND_HALF_UP

import pandas as pd
import pyarrow as pa

MONEY = pa.decimal128(18, 2)
RATE = pa.decimal128(7, 4)
DATE = pa.timestamp("us")
TEXT = pa.string()
ZERO = Decimal("0.00")
KEYS = ["purchase_year", "purchase_month"]
STATUSES = ("MATCHED", "UNPAID_PENDING", "ORPHAN_PAYMENT", "AMOUNT_MISMATCH")
FACT = pa.schema([
    ("order_id", TEXT), ("customer_id", TEXT), ("customer_unique_id", TEXT),
    ("customer_state", TEXT), ("customer_city", TEXT), ("order_status", TEXT),
    ("order_purchase_timestamp", DATE), ("order_delivered_customer_date", DATE),
    ("order_estimated_delivery_date", DATE), ("expected_total", MONEY),
    ("paid_total", MONEY), ("amount_difference", MONEY),
    ("reconciliation_status", TEXT), ("is_late_delivery", pa.bool_()),
    ("delivery_delay_days", pa.int32()), ("last_updated_batch", TEXT),
    ("updated_at", pa.timestamp("us", tz="UTC")),
    ("purchase_year", pa.int32()), ("purchase_month", pa.int32()),
])
KPI = pa.schema([
    ("purchase_year", pa.int32()), ("purchase_month", pa.int32()),
    ("customer_state", TEXT), ("total_orders", pa.int64()),
    ("total_expected_total", MONEY), ("total_paid_total", MONEY),
    ("unique_customers", pa.int64()), ("mismatch_rate_pct", RATE),
    ("late_delivery_rate_pct", RATE),
])
COLUMNS = {
    "orders": ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
               "order_delivered_customer_date", "order_estimated_delivery_date"],
    "order_items": ["order_id", "order_item_id", "price", "freight_value"],
    "order_payments": ["order_id", "payment_sequential", "payment_value"],
    "customers": ["customer_id", "customer_unique_id", "customer_state", "customer_city"],
}


def _sum_by_order(frame, key, amounts):
    # Exact replays are harmless. Conflicting versions require Silver resolution.
    frame = frame.drop_duplicates()
    if frame.duplicated(["order_id", key]).any():
        raise ValueError(f"Conflicting Silver rows for order_id and {key}")
    values = frame[amounts[0]].map(lambda v: Decimal(str(v)))
    for column in amounts[1:]:
        values = values + frame[column].map(lambda v: Decimal(str(v)))
    return values.groupby(frame.order_id).sum()


def reconcile(orders, order_items, order_payments, customers, batch_id):
    expected = _sum_by_order(order_items, "order_item_id", ["price", "freight_value"])
    paid = _sum_by_order(order_payments, "payment_sequential", ["payment_value"])
    orders = orders[COLUMNS["orders"]].drop_duplicates()
    buyers = customers[COLUMNS["customers"]].drop_duplicates()
    facts = orders.merge(paid.rename("paid_total"), on="order_id", how="outer",
                         validate="1:1", indicator=True)
    facts = facts.merge(buyers, on="customer_id", how="left", validate="m:1")
    facts["expected_total"] = facts.order_id.map(expected).fillna(ZERO)
    facts["paid_total"] = facts.paid_total.fillna(ZERO)
    facts["amount_difference"] = facts.expected_total - facts.paid_total
    facts["reconciliation_status"] = "AMOUNT_MISMATCH"
    facts.loc[facts.amount_difference.abs() <= Decimal("0.01"), "reconciliation_status"] = "MATCHED"
    facts.loc[facts.paid_total == ZERO, "reconciliation_status"] = "UNPAID_PENDING"
    facts.loc[facts._merge == "right_only", "reconciliation_status"] = "ORPHAN_PAYMENT"

    for name in FACT.names:
        if FACT.field(name).type == DATE:
            facts[name] = pd.to_datetime(facts[name])
    actual = facts.order_delivered_customer_date
    estimate = facts.order_estimated_delivery_date
    known = actual.notna() & estimate.notna()
    facts["is_late_delivery"] = (actual > estimate).astype("boolean").where(known)
    days = (actual.dt.normalize() - estimate.dt.normalize()).dt.days
    facts["delivery_delay_days"] = days.clip(lower=0).astype("Int32")
    purchase = facts.order_purchase_timestamp
    facts["purchase_year"] = purchase.dt.year.fillna(0).astype("int32")
    facts["purchase_month"] = purchase.dt.month.fillna(0).astype("int32")
    facts["last_updated_batch"] = batch_id
    facts["updated_at"] = pd.Timestamp.now(tz="UTC").floor("us")
    return facts[FACT.names]


def _percent(count, denominator):
    if denominator:
        return (Decimal(int(count)) * 100 / int(denominator)).quantize(
            Decimal("0.0001"), rounding=ROUND_HALF_UP)
    return None


def monthly_kpis(facts):
    orders = facts[facts.reconciliation_status != "ORPHAN_PAYMENT"]
    rows = []
    for key, group in orders.groupby(KEYS + ["customer_state"], dropna=False):
        late = group.is_late_delivery
        mismatch = group.reconciliation_status.eq("AMOUNT_MISMATCH")
        rows.append((*key, len(group), group.expected_total.sum(), group.paid_total.sum(),
                     group.customer_unique_id.nunique(), _percent(mismatch.sum(), len(group)),
                     _percent(late.sum(), late.count())))
    return pd.DataFrame(rows, columns=KPI.names)
