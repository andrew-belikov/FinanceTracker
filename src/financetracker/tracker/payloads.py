"""Side-effect-free conversion of T-Invest JSON payload values."""

from __future__ import annotations

from typing import Any


def to_int(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    try:
        return int(value)
    except (ValueError, TypeError):
        return default


def quotation_to_float(value: dict[str, Any] | None) -> float | None:
    if not value:
        return None
    return to_int(value.get("units")) + to_int(value.get("nano")) / 1e9


def money_to_float(value: dict[str, Any] | None) -> float | None:
    return quotation_to_float(value)


def json_value(payload: dict[str, Any], snake_name: str) -> Any:
    camel_name = "".join(
        part.capitalize() if index else part
        for index, part in enumerate(snake_name.split("_"))
    )
    return payload.get(camel_name, payload.get(snake_name))


def url_host(url: str) -> str:
    return url.split("//", 1)[1].split("/", 1)[0]


def url_path(url: str) -> str:
    parts = url.split("/", 3)
    return "/" + parts[3] if len(parts) > 3 else "/"


def required_quotation(value: object) -> float:
    """Parse an explicit T-Invest quotation without defaulting malformed input to zero."""
    if not isinstance(value, dict) or not {"units", "nano"}.intersection(value):
        raise ValueError("Missing broker quotation")

    def component(field: str) -> int:
        raw = value.get(field, 0)
        if isinstance(raw, bool) or not (
            isinstance(raw, int)
            or isinstance(raw, str) and raw.isascii() and raw.removeprefix("-").isdecimal()
        ):
            raise ValueError("Invalid broker quotation component")
        return int(raw)

    units, nano = component("units"), component("nano")
    if not -(2**63) <= units < 2**63 or abs(nano) >= 10**9 or units * nano < 0:
        raise ValueError("Broker quotation out of range")
    return units + nano / 1e9
