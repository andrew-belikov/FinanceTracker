"""Valuation-to-valuation returns, attribution and period reconciliation."""

from collections import defaultdict
from decimal import Decimal
from itertools import groupby

from financetracker.domain.daily_change import calculate_daily_change, pair_positions
from financetracker.domain.performance import compute_xirr, external_flows, twr_at_snapshots
from .common import kind, quantity

ZERO = Decimal(0)


def flows(query, start, end, operations):
    if not start or not end:
        return None
    if not query.sync(end["snapshot_at"]):
        return None
    if (
        start["currency"] != end["currency"]
        or end["currency"] == "UNKNOWN"
        or any(r["currency"] != end["currency"] for r in operations if kind(r) in ("deposit", "withdrawal"))
    ):
        query.warn("Несопоставимые валюты оценок или внешних потоков.")
        return None
    return list(external_flows(operations))


def changes(start, end, cash):
    deposits = withdrawals = profit = None
    if cash is not None:
        deposits = sum((amount for _, amount in cash if amount > 0), ZERO)
        withdrawals = -sum((amount for _, amount in cash if amount < 0), ZERO)
        if start["total_value"] is not None and end["total_value"] is not None:
            profit = end["total_value"] - start["total_value"] - deposits + withdrawals
    return dict(deposits=deposits, withdrawals=withdrawals, profit=profit)


def returns(query, points, operations, cash):
    result = dict(twr_pct=None, xirr_pct=None, drawdown_pct=None)
    if any(s["total_value"] is None or s["currency"] != points[-1]["currency"] for s in points):
        query.warn("Неполный или разновалютный ряд оценок.")
        return result
    first, last = points[0], points[-1]
    if first["snapshot_at"] >= last["snapshot_at"]:
        query.warn("Недостаточно разных моментов оценки.")
        return result
    try:
        xirr = compute_xirr(
            [
                (first["snapshot_at"], -float(first["total_value"])),
                *((dt, -float(amount)) for dt, amount in cash),
                (last["snapshot_at"], float(last["total_value"])),
            ]
        )
    except ArithmeticError:
        xirr = None
    if xirr is None:
        query.warn("Годовая XIRR не определена для этих потоков.")
    else:
        result["xirr_pct"] = Decimal(str(round(xirr * 100, 8)))
    if any(s["total_value"] <= 0 for s in points[:-1]) or any(
        b["snapshot_at"] <= a["snapshot_at"] for a, b in zip(points, points[1:])
    ):
        query.warn("Нет положительной последовательной базы для TWR.")
        return result
    series = twr_at_snapshots(points, operations)[2]
    peak = 1
    drawdown = 0
    for value in series:
        peak = max(peak, 1 + value)
        drawdown = min(drawdown, (1 + value) / peak - 1)
    result.update(
        twr_pct=Decimal(str(round(series[-1] * 100, 8))), drawdown_pct=Decimal(str(round(drawdown * 100, 8)))
    )
    return result


def event(row):
    group = kind(row)
    data = dict(kind=group, amount=row["amount"], figi=row.get("asset_ref"))
    if group in ("buy", "sell"):
        q = quantity(row)
        data.update(
            kind="trade",
            quantity_delta=None if q is None else q if group == "buy" else -q,
            unit_price=row.get("price"),
            accrued_int=row.get("accrued_int"),
            instrument_type=row.get("instrument_type"),
        )
    return data


def attribution(query, first, last, ops, currency, valid):
    grouped = defaultdict(list)
    for r in ops:
        if r.get("asset_ref") and kind(r) not in ("deposit", "withdrawal", "deduction"):
            grouped[r["asset_ref"]].append(r)
    endpoints = []
    for point in (first, last):
        holdings = defaultdict(list)
        if point:
            for r in query.db.positions[point["id"]]:
                if r.get("instrument_type") != "currency":
                    holdings[r["asset_ref"]].append(dict(r, figi=r["asset_ref"], asset_uid=r["asset_ref"]))
        endpoints.append(holdings)
    before, after = endpoints
    for ref in sorted(grouped.keys() | before.keys() | after.keys()):
        rows = grouped[ref]
        left, right = before[ref], after[ref]
        events = [event(r) for r in rows]
        unknown = (
            not valid
            or len(left) > 1
            or len(right) > 1
            or any(r["currency"] != currency for r in left + right + rows)
            or any(
                r.get("quantity") is None
                or r.get("position_value") is None
                or r.get("instrument_type") == "bond"
                and r.get("current_nkd") is None
                for r in left + right
            )
            or any(e["kind"] == "other" for e in events)
        )
        trades = [e for e in events if e["kind"] == "trade"]
        if (
            not left
            and not right
            and trades
            and (
                any(e["quantity_delta"] is None for e in trades)
                or sum(e["quantity_delta"] for e in trades) != 0
            )
        ):
            unknown = True
        parts = None
        if not unknown:
            report = calculate_daily_change(
                opening=0,
                closing=0,
                positions=pair_positions(left, right),
                cash_events=events,
                currency=currency,
            )
            if not report["incomplete_attribution"]:
                parts = report["components"]
                parts.pop("other")
        if parts is None:
            query.warn("Вклад части бумаг не подтверждён количеством, суммой или валютой.")
        yield dict(
            **query.assets[ref],
            currency=currency,
            components=parts,
            contribution=sum(parts.values(), ZERO) if parts else None,
        )


def open_result(query, last):
    if not last or last["currency"] == "UNKNOWN":
        return None
    positions = query.db.positions[last["id"]]
    values = [
        r["expected_yield"]
        for r in positions
        if r["currency"] == last["currency"] and r.get("expected_yield") is not None
    ]
    if values and len(values) != len(positions):
        query.warn("Открытый результат учитывает только известные позиции в валюте счёта.")
    return sum(values, ZERO) if values else last.get("expected_yield")


def summarize(query, first, rows, operations):
    last = rows[-1] if rows else None
    currency = last["currency"] if last else None
    cash = flows(query, first, last, operations)
    delta = changes(first, last, cash)
    profit = delta["profit"]
    if profit is None:
        query.warn("Нет базы или подтверждённых потоков для результата.")
    local = [r for r in operations if r["currency"] == currency]
    if len(local) != len(operations):
        query.warn("Компоненты в других валютах исключены.")
    assets = list(attribution(query, first, last, operations, currency, profit is not None))
    result = dict(
        start_at=first and first["snapshot_at"],
        end_at=last and last["snapshot_at"],
        opening=first and first["total_value"],
        closing=last and last["total_value"],
        currency=currency,
        **delta,
        net_investment=None if cash is None else delta["deposits"] - delta["withdrawals"],
        growth=None,
        realized=None,
        open_result=open_result(query, last),
        opening_currency=first and first["currency"],
        components=None,
        unallocated=None,
        twr_pct=None,
        xirr_pct=None,
        drawdown_pct=None,
        flows=None if cash is None else [dict(at=dt, amount=amount) for dt, amount in cash],
    )
    if profit is not None:
        result.update(returns(query, [first, *rows], local, cash))
        result["growth"] = last["total_value"] - first["total_value"]
        sells = [r for r in local if kind(r) == "sell"]
        if all(r.get("yield") is not None for r in sells):
            result["realized"] = sum((r["yield"] + (r.get("commission") or ZERO) for r in sells), ZERO)
        else:
            query.warn("Нет результата по части продаж.")
        components = {
            k: ZERO
            for k in (
                "prices",
                "accrual",
                "coupon_reset",
                "coupon",
                "dividend",
                "commission",
                "deduction",
                "tax",
                "tax_refund",
            )
        }
        for asset in assets:
            if asset["components"]:
                for k in ("prices", "accrual", "coupon_reset"):
                    components[k] += asset["components"][k]
        for r in local:
            group = kind(r)
            if group in components:
                components[group] += abs(r["amount"]) if group == "deduction" else r["amount"]
        result["unallocated"] = profit - sum((a["contribution"] or ZERO for a in assets), ZERO)
        result["components"] = dict(components, other=profit - sum(components.values(), ZERO))
        if result["components"]["other"]:
            query.warn("Есть необъяснённый остаток сверки.")
    return result, assets


def bounds(query):
    points = query.db.snapshots
    rows = [s for s in points if query.in_period(s["snapshot_date"])]
    query.observed(rows)
    previous = next((s for s in reversed(points) if query.start and s["snapshot_date"] < query.start), None)
    if previous and rows and (rows[0]["snapshot_date"] - previous["snapshot_date"]).days > 1:
        query.warn("Начальная оценка взята до пропуска дат.")
    return previous, rows


def performance(query):
    first, rows = bounds(query)
    if not query.start and len(rows) >= 2:
        first, rows = rows[0], rows[1:]
        query.warn("Расчёт доступен с первой сохранённой оценки.")
    if not rows:
        first = None
    # Even without an opening valuation we know which issues traded.
    operations = [
        r
        for r in query.executed
        if rows
        and r["date"] <= rows[-1]["snapshot_at"]
        and (
            r["date"] > first["snapshot_at"]
            if first
            else query.in_period(r["date"].astimezone(query.db.zone).date())
        )
    ]
    result, assets = summarize(query, first, rows, operations)
    view = query.p.get("view", "summary")
    if view == "by_asset":
        result.update(items=assets, totals=None)
    if view == "by_month":
        items = []
        index = 0
        # A missing opening for the first month need not invalidate later months.
        events = operations
        for month, group in groupby(rows, lambda s: str(s["snapshot_date"])[:7]):
            points = list(group)
            end = points[-1]
            begin = index
            while index < len(events) and events[index]["date"] <= end["snapshot_at"]:
                index += 1
            subtotal, _ = summarize(query, first, points, events[begin:index] if first else [])
            items.append(dict(month=month, **subtotal))
            first = end
        result.update(items=items, totals=None)
    return result
