"""Pure validation and merge logic. Dates are source-local, amounts exact."""
import csv
import io
import json
from decimal import Decimal

import pandas as pd
import pyarrow as pa

S, I, T, M = pa.string(), pa.int32(), pa.timestamp("us"), pa.decimal128(18, 2)
PURCHASE = "order_purchase_timestamp"
OPTIONAL = {"order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date"}
FIELDS = {
    "orders": dict(order_id=S, customer_id=S, order_status=S,
                   order_purchase_timestamp=T, order_approved_at=T,
                   order_delivered_carrier_date=T, order_delivered_customer_date=T,
                   order_estimated_delivery_date=T),
    "order_items": dict(order_id=S, order_item_id=I, product_id=S, seller_id=S,
                        shipping_limit_date=T, price=M, freight_value=M),
    "order_payments": dict(order_id=S, payment_sequential=I, payment_type=S,
                           payment_installments=I, payment_value=M),
    "customers": dict(customer_id=S, customer_unique_id=S, customer_zip_code_prefix=S,
                      customer_city=S, customer_state=S),
}
KEYS = {
    "orders": ["order_id"], "customers": ["customer_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
}
QUARANTINE = pa.schema(dict(batch_id=S, run_id=S, entity_name=S, source_file=S,
                            source_row_number=I, raw_record=S, error_reason=S,
                            quarantined_at=pa.timestamp("us", tz="UTC")))


def schema(entity):
    fields = FIELDS[entity].copy()
    if entity in ("order_items", "order_payments"):
        fields[PURCHASE] = T
    return pa.schema(fields)


def validate_csv(entity, payload):
    """Return typed rows and rejection details. Row numbers start at 1 after header."""
    reader = csv.reader(io.StringIO(payload.decode("utf-8-sig"), newline=""), strict=True)
    header = next(reader, [])
    fields = FIELDS[entity]
    if sorted(header) != sorted(fields):
        raise ValueError(f"Unexpected {entity} header: {header}")
    rows, rejected = {}, []

    def reject(number, raw, reason):
        rejected.append(dict(source_row_number=number, raw_record=json.dumps(raw),
                             error_reason=reason))

    for number, row in enumerate(reader, 1):
        if len(row) != len(header):
            reject(number, row, "INVALID_FIELD_COUNT")
        else:
            rows[number] = row
    raw = pd.DataFrame(list(rows.values()), index=list(rows), columns=header, dtype="string")
    del rows
    data = pd.DataFrame(index=raw.index)
    reasons = pd.Series("", index=raw.index, dtype="string")

    def flag(mask, reason):
        reasons.loc[mask & reasons.eq("")] = reason

    for name, kind in fields.items():
        values = raw[name].str.strip()
        missing = values.eq("")
        if name not in OPTIONAL:
            flag(missing, "MISSING_" + name.upper())
        invalid = "INVALID_" + name.upper()
        if kind == T:
            parsed = pd.to_datetime(values, format="%Y-%m-%d %H:%M:%S", errors="coerce")
            flag(~missing & parsed.isna(), invalid)
            data[name] = parsed.astype('datetime64[us]')
        elif kind == I:
            ok = values.str.fullmatch(r"[+-]?[0-9]{1,10}")
            numbers = pd.to_numeric(values.where(ok), errors="coerce")
            valid = ok & numbers.between(-2147483648, 2147483647)
            flag(~valid, invalid)
            data[name] = numbers.where(valid).astype("Int32")
        elif kind == M:
            ok = values.str.fullmatch(r"[+-]?[0-9]{1,16}(?:\.[0-9]{1,2})?")
            flag(~ok, invalid)
            amounts = values.where(ok, "0").map(Decimal)
            if name == "payment_value":
                flag(amounts.le(0), "NONPOSITIVE_PAYMENT_VALUE")
            else:
                flag(amounts.lt(0), "NEGATIVE_" + name.upper())
            data[name] = amounts
        else:
            data[name] = values
    for number, reason in reasons[reasons.ne("")].items():
        reject(number, raw.loc[number].to_dict(), reason)
    return data.loc[reasons.eq("")].reset_index(drop=True), rejected


def merge(entity, old, incoming):
    """Last valid occurrence wins. Compare only source fields, ignoring derived dates."""
    cols, keys = list(FIELDS[entity]), KEYS[entity]
    prior = old[cols].drop_duplicates(keys, keep="last").set_index(keys)
    batch = incoming[cols].drop_duplicates(keys, keep="last").set_index(keys)
    common = batch.index.intersection(prior.index)
    before, after = prior.loc[common], batch.loc[common]
    equal = before.eq(after) | (before.isna() & after.isna())
    changed = common[~equal.fillna(False).all(axis=1)]
    added = batch.index.difference(prior.index)
    delta = batch.loc[added.union(changed)].reset_index()
    stats = dict(rows_inserted=len(added), rows_updated=len(changed),
                 duplicates_removed=len(incoming) - len(delta))
    retained = prior.drop(index=changed)
    if delta.empty:
        merged = retained
    elif retained.empty:
        merged = delta.set_index(keys)
    else:
        merged = pd.concat([retained, delta.set_index(keys)])
    return merged.reset_index()[cols], delta, stats


def partition(entity, frame, orders):
    """Map to purchase month; unmatched rows use year=0000/month=00."""
    if entity == "orders":
        dates = frame[PURCHASE]
    else:
        key = "customer_id" if entity == "customers" else "order_id"
        lookup = orders.groupby(key)[PURCHASE].min()
        dates = pd.to_datetime(frame[key].map(lookup)).astype('datetime64[us]')
        if entity != "customers":
            frame = frame.assign(order_purchase_timestamp=dates)
    dates = pd.to_datetime(dates)
    groups = frame.groupby([dates.dt.year.fillna(0), dates.dt.month.fillna(0)])
    return {(int(y), int(m)): part for (y, m), part in groups}
