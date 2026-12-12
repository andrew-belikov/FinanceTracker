"""Pure cashflow aggregation used by datasets and monthly reporting."""

from collections.abc import Mapping
from datetime import date, timedelta
from decimal import Decimal


def _decimal(value: object) -> Decimal:
    if value is None:
        return Decimal("0")
    return Decimal(str(value))


def operation_cashflow(row: Mapping, group: str, amount: Decimal) -> tuple[str | None, Decimal]:
    """Classify a signed operation once for both calendar-based consumers."""
    from financetracker.domain.operations import IIS_TAX_DEDUCTION_CATEGORY, is_income_event_backed_tax_operation

    if group == "deposit":
        deduction = row.get("cashflow_category") == IIS_TAX_DEDUCTION_CATEGORY
        return ("iis_tax_deduction_income" if deduction else "deposits"), abs(amount)
    if group == "withdrawal":
        return "withdrawals", abs(amount)
    if group == "commission":
        return "commissions", abs(amount)
    if group == "income_tax" and amount and not is_income_event_backed_tax_operation(row.get("operation_type")):
        return ("operation_taxes" if amount < 0 else "operation_tax_refunds"), abs(amount)
    return None, Decimal(0)


def income_tax_components(row: Mapping) -> tuple[Decimal, Decimal]:
    """Preserve both signs on one day, with a fallback for older signed totals."""
    tax = _decimal(row.get("tax_amount"))
    return (
        _decimal(row.get("withheld_amount", max(-tax, Decimal(0)))),
        _decimal(row.get("refund_amount", max(tax, Decimal(0)))),
    )


def sum_decimal_values_for_snapshot_interval(
    values_by_day: dict[date, Decimal],
    previous_snapshot_date: date | None,
    current_snapshot_date: date,
) -> Decimal:
    """Aggregate values over ``(previous_snapshot_date, current_snapshot_date]``."""
    if previous_snapshot_date is None:
        return _decimal(values_by_day.get(current_snapshot_date))
    days = (current_snapshot_date - previous_snapshot_date).days
    if days < len(values_by_day):
        return sum(
            (_decimal(values_by_day.get(current_snapshot_date - timedelta(days=i))) for i in range(days)),
            Decimal(0),
        )
    return sum(
        (
            _decimal(value)
            for value_date, value in values_by_day.items()
            if previous_snapshot_date < value_date <= current_snapshot_date
        ),
        Decimal("0"),
    )


def normalize_operation_currency(value: object) -> str:
    currency = str(value or "").strip().upper()
    return currency or "UNKNOWN"


def add_operation_cashflow_by_currency_day(
    aggregates: dict[str, dict[str, dict[date, Decimal]]],
    *,
    currency: object,
    field: str,
    flow_date: date,
    amount: Decimal,
) -> None:
    currency_key = normalize_operation_currency(currency)
    values_by_day = aggregates.setdefault(currency_key, {}).setdefault(field, {})
    values_by_day[flow_date] = values_by_day.get(flow_date, Decimal("0")) + _decimal(amount)


def build_operation_cashflows_for_snapshot_interval(
    aggregates: dict[str, dict[str, dict[date, Decimal]]],
    previous_snapshot_date: date | None,
    current_snapshot_date: date,
) -> list[dict[str, object]]:
    fields = (
        "deposits", "withdrawals", "iis_tax_deduction_income", "commissions",
        "operation_taxes", "operation_tax_refunds",
    )
    result: list[dict[str, object]] = []
    for currency in sorted(aggregates):
        currency_values = aggregates[currency]
        fact: dict[str, object] = {"currency": currency}
        for field in fields:
            fact[field] = sum_decimal_values_for_snapshot_interval(
                currency_values.get(field, {}), previous_snapshot_date, current_snapshot_date
            )
        fact["net_external_flow"] = _decimal(fact["deposits"]) - _decimal(fact["withdrawals"])
        if any(_decimal(fact[field]) != 0 for field in fields):
            result.append(fact)
    return result


def rebase_twr_to_period(
    dates: list[date], twr: list[float], period_start: date, period_end_exclusive: date
) -> dict[date, float]:
    points = [(item_date, item_return) for item_date, item_return in zip(dates, twr) if item_date < period_end_exclusive]
    period_points = [(item_date, item_return) for item_date, item_return in points if item_date >= period_start]
    if not period_points:
        return {}
    pre_period_returns = [item_return for item_date, item_return in points if item_date < period_start]
    base_multiplier = 1.0 + (pre_period_returns[-1] if pre_period_returns else period_points[0][1])
    if base_multiplier == 0:
        return {}
    return {item_date: (1.0 + item_return) / base_multiplier - 1.0 for item_date, item_return in period_points}
