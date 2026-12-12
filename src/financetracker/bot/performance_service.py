from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from financetracker.domain.performance import (
    as_utc,
    external_flows,
    twr_at_snapshots,
    compute_xirr,
    project_run_rate_value,
)
from financetracker.bot.financials_repository import get_external_cashflows_raw
from financetracker.bot.portfolio_repository import get_latest_snapshot_with_id, get_portfolio_timeseries
from financetracker.bot.runtime import (
    fmt_decimal_rub,
    fmt_pct,
    fmt_rub,
    normalize_decimal,
    to_local_market_date,
)


def append_tax_refund_line(text_value: str, tax_refunds: Decimal | float | int) -> str:
    normalized_refunds = normalize_decimal(tax_refunds)
    if normalized_refunds <= 0:
        return text_value
    return f"{text_value}\nВозврат налога: {fmt_decimal_rub(normalized_refunds)}."


def append_income_currency_breakdown(
    text_value: str,
    rows: list[dict[str, Decimal | str]],
) -> str:
    if not rows:
        return text_value

    lines = [text_value, "", "💱 Доходы и налоги по валютам"]
    has_unknown = False
    for row in rows:
        currency = str(row.get("currency") or "UNKNOWN").strip().upper() or "UNKNOWN"
        has_unknown = has_unknown or currency == "UNKNOWN"

        def amount(field: str) -> str:
            value = normalize_decimal(row.get(field))
            if currency == "RUB":
                return fmt_decimal_rub(value)
            return f"{value:,.2f} {currency}".replace(",", " ")

        lines.append(
            f"• {currency}: купоны {amount('coupons')}; "
            f"дивиденды {amount('dividends')}; "
            f"налоги {amount('taxes')}; "
            f"возвраты {amount('tax_refunds')}"
        )
    if has_unknown:
        lines.append(
            "⚠️ UNKNOWN: валюта не определена; сумма не включена "
            "в базовые итоги."
        )
    return "\n".join(lines)


def render_twr_summary_text(
    *,
    last_date: date,
    last_value: float | None,
    last_twr_pct: float,
    xirr_value: float | None,
    projected_value: float | None,
    projection_date: date | None,
) -> str:
    calc_date_text = last_date.strftime("%d.%m.%Y")
    projection_date_text = projection_date.strftime("%d.%m.%Y") if projection_date is not None else "—"
    xirr_text = fmt_pct(xirr_value * 100.0, precision=2) if xirr_value is not None else "—"
    projection_text = fmt_rub(projected_value) if projected_value is not None else "—"

    return (
        "📈 *TWR и run-rate*\n"
        f"Дата расчёта: {calc_date_text}\n\n"
        f"*TWR периода*: {fmt_pct(last_twr_pct, precision=2)}\n"
        f"*Текущая стоимость*: {fmt_rub(last_value)}\n\n"
        f"*XIRR*: {xirr_text} годовых\n"
        f"*Run-rate на {projection_date_text}*: {projection_text}\n"
        "_Сценарий: без новых пополнений и выводов._"
        + ("\n⚠️ Последняя оценка отсутствует. Показан последний известный TWR." if last_value is None else "")
    )


def build_net_external_flow_by_day(external_cashflows: list[dict]) -> dict[date, float]:
    totals: dict[date, float] = {}
    for instant, amount in external_flows(external_cashflows):
        day = to_local_market_date(instant)
        totals[day] = totals.get(day, 0.0) + float(amount)
    return totals


def compute_twr_timeseries(session, account_id: str):
    return twr_at_snapshots(
        get_portfolio_timeseries(session, account_id),
        get_external_cashflows_raw(session, account_id),
    )


def build_xirr_external_cashflows(
    external_cashflows: list[dict], *, through: datetime | None = None,
) -> list[tuple[datetime, float]]:
    cutoff = as_utc(through) if through is not None else None
    return [
        (instant, -float(amount))
        for instant, amount in external_flows(external_cashflows)
        if cutoff is None or instant <= cutoff
    ]


def compute_portfolio_xirr_and_run_rate(
    session, account_id: str,
) -> tuple[float | None, float | None, date | None]:
    latest_snapshot = get_latest_snapshot_with_id(session, account_id)
    if not latest_snapshot or latest_snapshot.get("total_value") is None:
        return None, None, None
    return xirr_for_snapshot(latest_snapshot, get_external_cashflows_raw(session, account_id))


def portfolio_performance(session, account_id: str):
    """Use exactly the same observations and cashflows for both metrics."""
    snapshots = get_portfolio_timeseries(session, account_id)
    if len(snapshots) < 2:
        return None
    operations = get_external_cashflows_raw(session, account_id)
    return twr_at_snapshots(snapshots, operations), xirr_for_snapshot(snapshots[-1], operations)


def xirr_for_snapshot(
    latest_snapshot: dict, operations: list[dict],
) -> tuple[float | None, float | None, date | None]:
    if (latest_snapshot.get("snapshot_at") is None or latest_snapshot.get("total_value") is None
            or latest_snapshot.get("currency", "RUB") != "RUB"):
        return None, None, None
    terminal_dt = as_utc(latest_snapshot["snapshot_at"])
    cashflows = build_xirr_external_cashflows(operations, through=terminal_dt)
    current_value = float(latest_snapshot["total_value"])
    cashflows.append((terminal_dt, current_value))

    xirr_value = compute_xirr(cashflows)
    projection_date = date(latest_snapshot["snapshot_date"].year, 12, 31)
    projected_value = project_run_rate_value(
        current_value,
        xirr_value,
        latest_snapshot["snapshot_date"],
        projection_date,
    )
    return xirr_value, projected_value, projection_date
