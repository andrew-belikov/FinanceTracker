"""Public identities, coverage and shared provider value types."""

from collections import defaultdict
from datetime import datetime, date, UTC, timedelta
from decimal import Decimal
import hmac
import json

from financetracker.domain.assets import build_asset_alias_lookup, build_logical_asset_id, pick_alias_row
from financetracker.domain.operations import (
    EXECUTED_OPERATION_STATE,
    classify_operation_group,
    IIS_TAX_DEDUCTION_CATEGORY,
)


class Fault(Exception):
    def __init__(self, code="invalid_params", **details):
        self.code, self.details = code, details


def encode(value):
    def default(v):
        if isinstance(v, Decimal) and v.is_finite():
            return format(v, "f")
        if isinstance(v, datetime):
            return v.astimezone(UTC).isoformat().replace("+00:00", "Z")
        if isinstance(v, date):
            return v.isoformat()
        raise TypeError

    return json.dumps(
        value, default=default, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False
    ).encode()


def kind(row):
    group = classify_operation_group(row["operation_type"])
    if group == "deposit" and row.get("cashflow_category") == IIS_TAX_DEDUCTION_CATEGORY:
        return "deduction"
    if group == "income_tax":
        return "tax_refund" if row["amount"] > 0 else "tax"
    return group


def quantity(row):
    q = row.get("quantity_done")
    if q is None and row["state"] == EXECUTED_OPERATION_STATE:
        q = row.get("quantity")
    return None if q is None else Decimal(q)


def between(p, key, value):
    bounds = [(prefix + key, sign) for prefix, sign in (("min_", 1), ("max_", -1))]
    return all(k not in p or value is not None and sign * value >= sign * Decimal(p[k]) for k, sign in bounds)


class Query:
    def __init__(self, db, p, key, now):
        self.db, self.p, self.now = db, p, now
        self.today = now.astimezone(db.zone).date()
        self.start = date.fromisoformat(p["from"]) if "from" in p else None
        self.end = date.fromisoformat(p["to"]) if "to" in p else None
        self.warnings = []
        self.as_of = None
        self.key = key
        self.assets = {}
        aliases = build_asset_alias_lookup([r for r in db.aliases if r.get("asset_uid")])
        tickers = defaultdict(set)
        refs = {}
        rows = (
            db.aliases
            + db.eligible
            + db.operations
            + db.calendar
            + [r for group in db.positions.values() for r in group]
        )
        instruments = defaultdict(set)
        for row in rows:
            if row.get("figi") and row.get("instrument_uid"):
                instruments[row["figi"]].add(row["instrument_uid"])
        for r in rows:
            alias = pick_alias_row(r, *aliases) or {}
            matches = instruments.get(r.get("figi"), ())
            instrument = r.get("instrument_uid")
            if not instrument and len(matches) == 1:
                instrument = next(iter(matches))
            identity = build_logical_asset_id(
                asset_uid=r.get("asset_uid") or alias.get("asset_uid"),
                instrument_uid=instrument,
                figi=r.get("figi"),
            )
            if not identity:
                continue
            if identity not in refs:
                refs[identity] = self.ref("a", identity)
            ref = r["asset_ref"] = refs[identity]
            asset = self.assets.setdefault(ref, dict(asset_ref=ref, name=None, ticker=None, asset_class=None))
            for field, source in (("name", "name"), ("ticker", "ticker"), ("asset_class", "instrument_type")):
                value = r.get(source)
                if value and value not in (identity, r.get("figi"), r.get("instrument_uid"), db.account):
                    asset[field] = asset[field] or value
                    if field == "ticker":
                        tickers[value.upper()].add(ref)
        self.selected = []
        for symbol in p.get("assets", []):
            matches = {symbol} if symbol in self.assets else tickers[symbol.upper()]
            if len(matches) > 1:
                raise Fault(
                    "ambiguous_asset",
                    candidates=[
                        dict(asset_ref=k, name=self.assets[k]["name"], issue=self.assets[k]["ticker"])
                        for k in sorted(matches)
                    ],
                )
            if not matches:
                raise Fault()
            self.selected.extend(matches)
        self.selected = sorted(set(self.selected))
        by_id = {r["operation_id"]: r for r in db.operations}
        for r in db.operations:
            parent = by_id.get(r.get("parent_operation_id"))
            if parent and not r.get("asset_ref") and kind(r) in ("commission", "tax", "tax_refund"):
                r["asset_ref"] = parent.get("asset_ref")
        self.executed = [r for r in db.operations if r["state"] == EXECUTED_OPERATION_STATE]

    def ref(self, prefix, *parts):
        return (
            prefix
            + "_"
            + hmac.digest(self.key, encode([prefix, self.db.account, *parts]), "sha256").hex()[:32]
        )

    def asset(self, row):
        asset = self.assets.get(
            row.get("asset_ref"), dict(asset_ref=None, name=None, ticker=None, asset_class=None)
        ).copy()
        for source, label in (("ticker", "ticker"), ("name", "name"), ("instrument_type", "asset_class")):
            if row.get(source) and row[source] not in (
                row.get("figi"),
                row.get("instrument_uid"),
                row.get("asset_uid"),
                self.db.account,
            ):
                asset[label] = row[source]
        return asset

    def warn(self, message):
        if message not in self.warnings:
            self.warnings.append(message)

    def sync(self, end):
        if not self.db.synced or self.db.synced < end:
            self.warn("Загрузка операций до конца интервала не подтверждена.")
            return False
        return True

    def in_period(self, day):
        return not self.start or self.start <= day <= self.end

    def observed(self, rows):
        if not rows:
            self.warn("Нет оценок за период.")
            return
        self.as_of = rows[-1]["snapshot_at"]
        if self.start and (rows[0]["snapshot_date"] > self.start or rows[-1]["snapshot_date"] < self.end):
            self.warn("Границы периода покрыты не полностью.")
        if not self.end and self.now - self.as_of > timedelta(days=1):
            self.warn("Последней оценке больше суток.")
        if any(s["total_value"] is None or s["currency"] == "UNKNOWN" for s in rows):
            self.warn("Есть неполные оценки.")
        if any((b["snapshot_date"] - a["snapshot_date"]).days > 1 for a, b in zip(rows, rows[1:])):
            self.warn("Есть пропуски календарных дат.")
