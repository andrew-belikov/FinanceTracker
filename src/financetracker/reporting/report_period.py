"""Calendar defaults and input validation shared by HTTP and monthly reports."""

from datetime import datetime

from financetracker.reporting.runtime import TZ


class ReportRequestError(ValueError):
    """The requested period is invalid regardless of data availability."""


def _integer_in_range(field: str, value: object, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ReportRequestError(f"Поле {field} должно быть целым числом.")
    if not minimum <= value <= maximum:
        raise ReportRequestError(f"Поле {field} должно быть в диапазоне {minimum}..{maximum}.")
    return value


def resolve_request_period(payload: dict[str, object], *, now: datetime | None = None) -> tuple[int, int]:
    """Only omitted JSON fields default to the current local month."""
    current = now.astimezone(TZ) if now is not None else datetime.now(TZ)
    return (
        _integer_in_range("year", payload.get("year", current.year), 1900, 2100),
        _integer_in_range("month", payload.get("month", current.month), 1, 12),
    )


def resolve_monthly_report_period(
    *,
    year: int | None = None,
    month: int | None = None,
    now: datetime | None = None,
) -> tuple[int, int]:
    """Keep the internal Python API where None means omitted."""
    fields = {"year": year, "month": month}
    return resolve_request_period({key: value for key, value in fields.items() if value is not None}, now=now)
