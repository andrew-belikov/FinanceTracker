"""Operations and cashflow read model."""

from datetime import datetime
from functools import partial
from decimal import Decimal
from sqlalchemy import bindparam

from financetracker.bot.runtime import (
    DEPOSIT_OPERATION_TYPES,
    EXECUTED_OPERATION_STATE,
    IIS_TAX_DEDUCTION_CATEGORY,
    TZ,
)
from financetracker.database import asset_performance
from financetracker.database.asset_performance import compute_realized_by_asset, compute_income_by_asset_net  # noqa: F401
from financetracker.domain.operations import COUPON_TYPES, DIVIDEND_TYPES
from financetracker.database.operations import operations_dedup_statement

get_unrealized_at_period_end = partial(asset_performance.get_unrealized_at_period_end, zone=TZ)


def get_year_financials_from_operations(session, account_id: str, start_dt: datetime, end_dt: datetime, *, currency: str = "RUB") -> dict[str, Decimal]:
    row = session.execute(
        operations_dedup_statement(
            """
            SELECT
                COALESCE(SUM(CASE
                    WHEN operation_type IN :deposit_types
                         AND COALESCE(cashflow_category, '') <> :deduction_category
                    THEN amount ELSE 0 END), 0) AS deposits,
                COALESCE(SUM(CASE
                    WHEN operation_type IN :deposit_types
                         AND cashflow_category = :deduction_category
                    THEN ABS(amount) ELSE 0 END), 0) AS iis_tax_deduction_income,
                COALESCE(SUM(CASE
                    WHEN operation_type IN :dividends THEN amount
                    ELSE 0
                END), 0) AS dividend_net,
                COALESCE(SUM(CASE
                    WHEN operation_type IN :coupons THEN amount
                    ELSE 0
                END), 0) AS coupon_net
            FROM operations_dedup
            WHERE account_id = :account_id
              AND date >= :start_dt
              AND date < :end_dt
              AND state = :executed_state
              AND UPPER(currency) = :currency
            """
        ).bindparams(
            bindparam("deposit_types", expanding=True),
            bindparam("coupons", expanding=True), bindparam("dividends", expanding=True),
        ),
        {
            "account_id": account_id, "currency": currency.upper(),
            "start_dt": start_dt,
            "end_dt": end_dt,
            "deposit_types": DEPOSIT_OPERATION_TYPES,
            "coupons": COUPON_TYPES, "dividends": DIVIDEND_TYPES,
            "deduction_category": IIS_TAX_DEDUCTION_CATEGORY,
            "executed_state": EXECUTED_OPERATION_STATE,
        },
    ).mappings().one()

    dividend_net = Decimal(row["dividend_net"] or 0)
    coupon_net = Decimal(row["coupon_net"] or 0)
    iis_tax_deduction_income = Decimal(row["iis_tax_deduction_income"] or 0)
    income_net = dividend_net + coupon_net

    return {
        "deposits": Decimal(row["deposits"] or 0),
        "income_net": income_net,
        "dividend_net": dividend_net,
        "coupon_net": coupon_net,
        "iis_tax_deduction_income": iis_tax_deduction_income,
    }
