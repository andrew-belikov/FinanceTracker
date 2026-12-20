"""Explicit public projections. All filters apply before counts and totals."""

from collections import defaultdict
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP

from financetracker.domain.assets import SNAPSHOT_TOTAL_FIELDS, build_reconciliation_by_asset_type
from financetracker.domain.operations import EXECUTED_OPERATION_STATE, INCOME_OPERATION_TYPE_MAP
from financetracker.domain.payouts import resolve_payout_amount
from .common import Fault, between, kind, quantity
from .returns import bounds, changes, flows, ZERO


def sort_rows(rows, key, descending):
    rows.sort(key=lambda r: r["ref"])
    rows.sort(key=lambda r: r[key] or ZERO, reverse=descending)
    rows.sort(key=lambda r: r[key] is None)


def snapshot(q):
    p = q.p
    day = p.get("date")
    points = q.db.snapshots
    point = next((s for s in reversed(points) if not day or str(s["snapshot_date"]) <= day), None)
    if not point or day and str(point["snapshot_date"]) != day and p.get("match", "exact") == "exact":
        raise Fault(
            "no_snapshot",
            before=point and point["snapshot_date"],
            after=next((s["snapshot_date"] for s in points if str(s["snapshot_date"]) > day), None),
        )
    q.as_of = point["snapshot_at"]
    if day and str(point["snapshot_date"]) != day:
        q.warn("Использована более ранняя оценка.")
    if not day and q.now - q.as_of > timedelta(days=1):
        q.warn("Последней оценке больше суток.")
    rows = q.db.positions.get(point["id"], [])
    classes = {k: point.get(v) for k, v in SNAPSHOT_TOTAL_FIELDS.items() if k != "future"}
    _, _, gap = build_reconciliation_by_asset_type(point, rows)
    if (
        point["total_value"] is None
        or point["currency"] == "UNKNOWN"
        or any(r.get("position_value") is None or r["currency"] != point["currency"] for r in rows)
    ):
        gap = None
        q.warn("Сумма позиций неполна или валюты несопоставимы.")
    if any(v is None for v in classes.values()):
        q.warn("Не все суммы классов известны.")
    if gap:
        q.warn("Сумма позиций отличается от оценки счёта.")
    items = []
    totals = defaultdict(list)
    for index, r in enumerate(rows):
        if q.selected and r["asset_ref"] not in q.selected:
            continue
        asset = q.asset(r)
        if "asset_class" in p and asset["asset_class"] != p["asset_class"]:
            continue
        values = dict(
            value=r.get("position_value"), weight_pct=r.get("weight_pct"), result=r.get("expected_yield")
        )
        if all(between(p, k, v) for k, v in values.items()):
            items.append(
                dict(
                    **asset,
                    **values,
                    ref=q.ref("p", point["id"], r.get("id", index)),
                    currency=r["currency"],
                    quantity=r.get("quantity"),
                    price=r.get("current_price"),
                    nkd=r.get("current_nkd"),
                    result_pct=r.get("expected_yield_pct"),
                )
            )
            totals[r["currency"]].append(values["value"])
    sort_rows(
        items,
        {"weight": "weight_pct"}.get(p.get("sort"), p.get("sort", "value")),
        p.get("order", "desc") == "desc",
    )
    return dict(
        date=point["snapshot_date"],
        at=q.as_of,
        currency=point["currency"],
        value=point["total_value"],
        classes=classes,
        cash=point.get("total_currencies"),
        gap=gap,
        items=items,
        totals=[
            dict(currency=c, value=sum(v, ZERO) if None not in v and c != "UNKNOWN" else None)
            for c, v in sorted(totals.items())
        ],
    )


def bucket(s, interval):
    d = s["snapshot_date"]
    return {
        "day": d,
        "intraday": s["id"],
        "week": d.isocalendar()[:2],
        "month": (d.year, d.month),
        "quarter": (d.year, (d.month - 1) // 3),
        "year": d.year,
    }[interval]


def history(q):
    previous, rows = bounds(q)
    interval = q.p.get("interval", "day")
    points = {bucket(r, interval): r for r in rows}
    if interval == "intraday":
        if q.db.baseline and (not previous or previous["snapshot_at"] < q.db.baseline["snapshot_at"]):
            previous = q.db.baseline
        q.warn("Внутридневные наблюдения ограничены сроком хранения и временем сбора.")
    items = []
    events = iter(q.executed)
    event = next(events, None)
    missing = {}
    prior = previous
    for s in rows:
        k = bucket(s, interval)
        if prior:
            missing[k] = missing.get(k, 0) + max(0, (s["snapshot_date"] - prior["snapshot_date"]).days - 1)
        prior = s
    for k, point in points.items():
        day, at = point["snapshot_date"], point["snapshot_at"]
        base = dict(
            date=day,
            at=at,
            gap_days=missing.get(k, 0),
        )
        if q.selected:
            positions = defaultdict(list)
            for r in q.db.positions.get(point["id"], []):
                positions[r["asset_ref"]].append(r)
            for ref in q.selected:
                matches = positions[ref]
                r = matches[0] if len(matches) == 1 else {}
                if not r or r.get("current_price") is None:
                    q.warn("Нет однозначной позиции или цены на части дат. Котировки не восстановлены.")
                items.append(
                    dict(
                        **base,
                        **q.asset(r or q.assets[ref]),
                        held=True if matches else False,
                        price=r.get("current_price"),
                        quantity=r.get("quantity"),
                        value=r.get("position_value"),
                        weight_pct=r.get("weight_pct"),
                        currency=r.get("currency"),
                    )
                )
        else:
            ops = []
            while event and event["date"] <= at:
                if previous and event["date"] > previous["snapshot_at"]:
                    ops.append(event)
                event = next(events, None)
            if not previous:
                q.warn("Для первой точки нет предыдущей оценки.")
            items.append(
                dict(
                    **base,
                    value=point["total_value"],
                    currency=point["currency"],
                    start_at=previous and previous["snapshot_at"],
                    **changes(previous, point, flows(q, previous, point, ops)),
                )
            )
        previous = point
    return dict(items=items, totals=None)


def income_taxes(q):
    """Use an explicit parent or the unique local income group before filtering."""
    groups = defaultdict(list)
    taxes = defaultdict(list)
    unlinked = defaultdict(list)
    ambiguous = set()
    for r in q.executed:
        typ, field = INCOME_OPERATION_TYPE_MAP.get(r["operation_type"], (None, None))
        if r["currency"] == "UNKNOWN":
            continue
        key = (r.get("figi"), r["date"].astimezone(q.db.zone).date(), typ, r["currency"])
        if kind(r) in ("tax", "tax_refund") and r.get("parent_operation_id"):
            taxes[r["parent_operation_id"], r["currency"]].append(r)
        elif r.get("figi") and field == "gross":
            groups[key].append(r["operation_id"])
        elif r.get("figi") and field == "tax":
            unlinked[key].append(r)
    for key, rows in unlinked.items():
        ids = groups[key]
        if len(ids) == 1:
            taxes[ids[0], key[-1]].extend(rows)
        else:
            ambiguous.update(ids)
    return taxes, ambiguous


def operations(q):
    p = q.p
    q.as_of = q.db.synced
    after = through = None
    if "after_at" in p:
        after, through = (datetime.fromisoformat(p[k]) for k in ("after_at", "through_at"))
    if q.as_of and q.now - q.as_of > timedelta(hours=1):
        q.warn("Последней синхронизации больше часа.")
    if through:
        q.sync(through)
    elif q.end and q.end < q.today:
        q.sync(datetime.combine(q.end, datetime.max.time(), q.db.zone))
    elif not q.as_of or q.now - q.as_of > timedelta(hours=1) or q.end and q.end > q.today:
        q.warn("Операции могут быть устаревшими или период ещё не завершён.")
    taxes, ambiguous = income_taxes(q)
    items = []
    totals = defaultdict(list)
    for r in q.db.operations:
        at = r["date"]
        if not (after < at <= through if after else q.in_period(at.astimezone(q.db.zone).date())):
            continue
        if q.selected and r.get("asset_ref") not in q.selected:
            continue
        amount = r["amount"]
        if not between(p, "amount", abs(amount)) or (
            "direction" in p and not (amount > 0 if p["direction"] == "in" else amount < 0)
        ):
            continue
        op = r["operation_id"]
        parent = r.get("parent_operation_id")
        item = dict(
            **q.asset(r),
            ref=q.ref("o", op),
            type=r["operation_type"],
            status=r["state"] or "UNKNOWN",
            currency=r["currency"],
        )
        if any(k in p and p[k] != item[k] for k in ("ref", "asset_class", "currency", "type", "status")):
            continue
        if r["currency"] == "UNKNOWN" or not r["state"]:
            q.warn("Есть операции с неизвестной валютой или статусом.")
        group = kind(r)
        gross = net = None
        if r["state"] == EXECUTED_OPERATION_STATE:
            totals[item["type"], r["currency"]].append(amount)
            if group in ("coupon", "dividend"):
                gross = amount
                related = taxes[op, r["currency"]]
                if op in ambiguous:
                    q.warn("Налог общей выплаты нельзя однозначно распределить между операциями.")
                elif related and r["currency"] != "UNKNOWN":
                    net = gross + sum(t["amount"] for t in related)
        items.append(
            dict(
                **item,
                at=at,
                amount=amount,
                group=group,
                quantity=quantity(r),
                price=r.get("price"),
                commission=r.get("commission"),
                nkd=r.get("accrued_int"),
                result=r.get("yield"),
                parent_ref=q.ref("o", parent) if parent else None,
                gross=gross,
                net=net,
            )
        )
    sort_rows(items, "amount" if p.get("sort") == "amount" else "at", p.get("order") == "desc")
    return dict(
        items=items,
        totals=[
            dict(type=t, currency=c, count=len(v), amount=sum(v, ZERO) if c != "UNKNOWN" else None)
            for (t, c), v in sorted(totals.items())
        ],
    )


def calendar(q):
    start, end = q.today, q.today + timedelta(days=89)
    if q.start and not start <= q.start <= q.end <= end:
        raise Fault()
    q.start, q.end = q.start or start, q.end or end
    if q.db.horizon < (q.end - start).days + 1:
        q.warn("Период шире настроенного окна сбора.")
    tracked = {
        r["asset_ref"]
        for r in q.db.eligible
        if (not q.selected or r["asset_ref"] in q.selected)
        and ("type" not in q.p or q.p["type"] == ("coupon" if r["instrument_type"] == "bond" else "dividend"))
    }
    current = {
        r["asset_ref"]
        for r in q.db.calendar
        if r["payment_date"] >= start and r["fetched_at"].astimezone(q.db.zone).date() >= start
    }
    if tracked - current:
        q.warn("Нет подтверждения свежести расписания по части бумаг.")
    previous = {}
    same_day = {}
    batch_date = None
    items = []
    totals = defaultdict(list)
    for r in q.db.calendar:
        day = r["payment_date"]
        typ, currency = r["event_type"], r["currency"]
        if (
            q.selected
            and r["asset_ref"] not in q.selected
            or q.p.get("type", typ) != typ
            or q.p.get("currency", currency) != currency
        ):
            continue
        key = (r["figi"], r.get("instrument_uid"), currency)
        unit = r["amount_per_unit"]
        if day != batch_date:
            previous.update(same_day)
            same_day.clear()
            batch_date = day
        prior = previous.get(key)
        if typ == "coupon" and unit and unit > 0 and currency != "UNKNOWN":
            same_day[key] = (day, unit)
        if not q.in_period(day):
            continue
        gross = r["expected_amount"]
        if gross is None and unit is not None:
            gross = (unit * r["quantity"]).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
        fallback = prior[1] if prior and prior[0] < day else None
        net, estimated = resolve_payout_amount(
            dict(r, expected_amount=gross, previous_coupon_amount_per_unit=fallback), q.db.tax
        )
        if estimated:
            unit = fallback
            gross = (unit * r["quantity"]).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
        if gross is None or currency == "UNKNOWN":
            q.warn("Сумма или валюта части выплат неизвестна.")
        status = "unknown" if gross is None else "estimated" if estimated else "published"
        item = dict(
            **q.asset(r),
            ref=q.ref("e", r["id"]),
            date=day,
            type=typ,
            status=status,
            source={"estimated": "previous_coupon", "published": "schedule", "unknown": None}[status],
            currency=currency,
            quantity=r["quantity"],
            unit=unit,
            gross=gross,
            net=net,
            tax_rate_pct=q.db.tax,
            fetched_at=r["fetched_at"],
        )
        items.append(item)
        totals[str(day)[:7], currency].append(item)
    items.sort(key=lambda r: (r["date"], r["ref"]))
    q.as_of = max((r["fetched_at"] for r in items), default=None)
    if not items:
        q.warn("Нет событий с подтверждённым временем сбора.")
    elif any(
        r["fetched_at"] != q.as_of or r["fetched_at"].astimezone(q.db.zone).date() < start for r in items
    ):
        q.warn("Часть календаря устарела.")

    def total(month, currency, group):
        known = [r for r in group if r["gross"] is not None and currency != "UNKNOWN"]
        return dict(
            month=month,
            currency=currency,
            unknown_count=sum(r["gross"] is None for r in group),
            approximate=any(r["status"] != "published" for r in group) or currency == "UNKNOWN",
            gross=sum(r["gross"] for r in known) if known else None,
            net=sum(r["net"] for r in known) if known else None,
        )

    return dict(items=items, totals=[total(m, c, g) for (m, c), g in sorted(totals.items())])
