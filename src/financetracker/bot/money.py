"""Currency and percentage display without application startup or database access."""
from decimal import Decimal

from financetracker.domain.cashflows import normalize_operation_currency


def currency_label(currency: object) -> str:
    code = normalize_operation_currency(currency)
    return "₽" if code == "RUB" else code


def fmt_rub(x: Decimal | float | None, precision: int = 0) -> str:
    if x is None:
        return "—"
    fmt = f"{{:,.{precision}f}} ₽"
    return fmt.format(x).replace(",", " ")


def fmt_decimal_rub(x: Decimal | float | int | None, precision: int = 2) -> str:
    if x is None:
        x = Decimal("0")
    return fmt_rub(x, precision=precision)


def fmt_pct(x: float | None, precision: int = 2) -> str:
    if x is None:
        return "—"
    fmt = f"{{:+.{precision}f}} %"
    return fmt.format(x)


def fmt_signed_amount(x: Decimal | float, precision: int = 2) -> str:
    value = f"{x:,.{precision}f}".replace(",", " ")
    if "." in value:
        value = value.rstrip("0").rstrip(".")
    return value if value.startswith("-") else f"+{value}"


def fmt_plain_pct(x: float, precision: int = 2) -> str:
    value = f"{x:.{precision}f}"
    if "." in value:
        value = value.rstrip("0").rstrip(".")
    return value


def fmt_compact_rub(x: float | None, precision: int = 1, signed: bool = False) -> str:
    if x is None:
        return "—"

    abs_value = abs(x)
    if abs_value >= 1_000_000:
        scaled = x / 1_000_000
        unit = "млн ₽"
    elif abs_value >= 1_000:
        scaled = x / 1_000
        unit = "тыс ₽"
    else:
        fmt = "{:+,.0f}" if signed else "{:,.0f}"
        return f"{fmt.format(x).replace(',', ' ')} ₽"

    fmt = f"{{:+,.{precision}f}}" if signed else f"{{:,.{precision}f}}"
    value = fmt.format(scaled).replace(",", " ")
    if "." in value:
        value = value.rstrip("0").rstrip(".")
    return f"{value} {unit}"


def fmt_compact_pct(x: float | None, precision: int = 1, signed: bool = False) -> str:
    if x is None:
        return "—"

    fmt = f"{{:+.{precision}f}}" if signed else f"{{:.{precision}f}}"
    value = fmt.format(x)
    if "." in value:
        value = value.rstrip("0").rstrip(".")
    return f"{value} %"
