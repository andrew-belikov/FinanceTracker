"""Validate the entire observation before replacing any persisted holdings."""

from __future__ import annotations

import json

from financetracker.tracker.payloads import json_value, required_quotation


def compute_expected_yield_pct(
    expected_yield: float | None,
    position_value: float | None,
) -> float | None:
    if expected_yield is None or position_value is None:
        return None
    invested = position_value - expected_yield
    return expected_yield / invested * 100.0 if invested else None


def _currency(money: dict, default: str) -> str:
    raw = money.get("currency", default)
    if raw is None or isinstance(raw, str) and not raw.strip():
        return "UNKNOWN"
    if not isinstance(raw, str):
        raise ValueError("Invalid currency in portfolio response")
    return raw.strip().upper()


def _optional_amount(value: dict | None, currency: str) -> float | None:
    # Empty optional protobuf values are not proof of a zero price. Preserve
    # the raw position without mixing a differently denominated amount.
    if value is None or isinstance(value, dict) and value.keys() <= {"currency"}:
        return None
    amount = required_quotation(value)
    return amount if _currency(value, currency) == currency else None


def _position_fields(pos: dict, total_value: float, portfolio_currency: str) -> dict:
    if not isinstance(pos, dict) or not isinstance(pos.get("figi"), str) or not pos["figi"].strip():
        raise ValueError("Invalid portfolio position identity")
    for field in ("instrument_uid", "position_uid", "asset_uid", "instrument_type"):
        raw = json_value(pos, field)
        if raw is not None and not isinstance(raw, str):
            raise ValueError("Invalid portfolio position metadata")
    quantity = required_quotation(pos.get("quantity"))
    price = pos.get("currentPrice")
    if price is not None and not isinstance(price, dict):
        raise ValueError("Invalid position price")
    currency = _currency(price or {}, "UNKNOWN")
    current_price = _optional_amount(price, currency)
    position_value = quantity * current_price if current_price is not None else None
    current_nkd = _optional_amount(json_value(pos, "current_nkd"), currency)
    expected_yield = _optional_amount(pos.get("expectedYield"), currency)
    weight = None
    if total_value and position_value is not None and currency == portfolio_currency:
        weight = position_value / total_value * 100.0

    return {
        "figi": pos["figi"],
        "instrument_uid": json_value(pos, "instrument_uid"),
        "position_uid": json_value(pos, "position_uid"),
        "asset_uid": json_value(pos, "asset_uid"),
        "instrument_type": pos.get("instrumentType"),
        "quantity": quantity,
        "currency": currency,
        "current_price": current_price,
        "current_nkd": current_nkd,
        "position_value": position_value,
        "expected_yield": expected_yield,
        "expected_yield_pct": compute_expected_yield_pct(expected_yield, position_value),
        "weight_pct": weight,
        "raw_payload_json": json.dumps(pos, ensure_ascii=False, sort_keys=True, allow_nan=False),
    }


def parse_portfolio(portfolio: dict, currency: str) -> tuple[dict, list[dict]]:
    if not isinstance(portfolio, dict) or not isinstance(portfolio.get("positions"), list):
        raise ValueError("Missing portfolio positions")
    money = portfolio.get("totalAmountPortfolio")
    total = required_quotation(money)
    if _currency(money, currency) != currency or not currency or currency == "UNKNOWN":
        raise ValueError("Unexpected currency in portfolio total value")
    if abs(total) >= 10**16:
        raise ValueError("Portfolio total value exceeds storage precision")
    expected = _optional_amount(portfolio.get("expectedYield"), currency)
    aggregates = {
        "total_value": total,
        "total_shares": _optional_amount(portfolio.get("totalAmountShares"), currency),
        "total_bonds": _optional_amount(portfolio.get("totalAmountBonds"), currency),
        "total_etf": _optional_amount(portfolio.get("totalAmountEtf"), currency),
        "total_currencies": _optional_amount(portfolio.get("totalAmountCurrencies"), currency),
        "total_futures": _optional_amount(portfolio.get("totalAmountFutures"), currency),
        "expected_yield": expected,
        "expected_yield_pct": compute_expected_yield_pct(expected, total),
    }
    return aggregates, [_position_fields(pos, total, currency) for pos in portfolio["positions"]]
