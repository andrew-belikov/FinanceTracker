"""Display-only formatting shared by reporting narrative, charts and HTML."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo
from decimal import Decimal
from typing import Any

from financetracker.domain.cashflows import normalize_operation_currency
from financetracker.reporting.runtime import fmt_decimal_rub, fmt_pct


def to_decimal(value: Any) -> Decimal:
    if value in (None, ""):
        return Decimal("0")
    return Decimal(str(value))


def display_rub(value: Any, *, precision: int = 0) -> str:
    if value is None:
        return "—"
    return fmt_decimal_rub(value, precision=precision)


def display_nominal_currency(value: Any, currency: str | None) -> str:
    if value is None:
        return "—"
    unit = normalize_operation_currency(currency)
    if unit == "RUB":
        return display_rub(value, precision=2)
    return f"{to_decimal(value):.2f} {unit}"


def display_pct(value: Any, *, precision: int = 2) -> str:
    if value is None:
        return "—"
    return fmt_pct(float(to_decimal(value)), precision=precision)


def display_pct_compact(value: Any, *, precision: int = 1) -> str:
    if value is None:
        return "—"
    quantizer = Decimal("1") if precision == 0 else Decimal(f"1.{'0' * precision}")
    decimal_value = to_decimal(value).quantize(quantizer)
    return f"{format(decimal_value, f'.{precision}f').replace('.', ',')}%"


def display_delta_pp(value: Any, *, precision: int = 1) -> str:
    decimal_value = to_decimal(value)
    sign = "+" if decimal_value > 0 else ""
    quantizer = Decimal("1") if precision == 0 else Decimal(f"1.{'0' * precision}")
    formatted = format(decimal_value.quantize(quantizer), f".{precision}f").replace(".", ",")
    return f"{sign}{formatted} п.п."


def display_date(value: str | None) -> str:
    return datetime.fromisoformat(value).strftime("%d.%m.%Y") if value else "—"


def display_day(value: str | None) -> str:
    return datetime.fromisoformat(value).strftime("%d.%m") if value else "—"


def valuation_label(payload: dict) -> str:
    raw = payload["summary_metrics"].get("valuation_at")
    if not raw:
        return "на конец месяца"
    instant = datetime.fromisoformat(raw)
    return instant.astimezone(ZoneInfo(payload["meta"]["timezone"])).strftime("на %d.%m.%Y %H:%M:%S %Z")


def valuation_summary(payload: dict) -> dict:
    """Adapt both legacy calendar-only payloads and timestamped results for display."""
    summary = payload["summary_metrics"]
    if "valuation_pnl_abs" not in summary:
        return summary
    return {
        **summary,
        "period_pnl_abs": summary["valuation_pnl_abs"],
        "period_pnl_pct": summary.get("valuation_pnl_pct"),
    }


def display_timestamp(value: Any) -> str:
    if value in (None, ""):
        return "—"
    dt_value = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return dt_value.strftime("%d.%m.%Y %H:%M %Z").strip() if dt_value.tzinfo else dt_value.strftime("%d.%m.%Y %H:%M")
