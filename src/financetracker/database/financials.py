"""Period cash flows and taxes read from executed operations only."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

from sqlalchemy import bindparam

from financetracker.common.time_utils import local_civil_bounds_to_utc
from financetracker.database.operations import operations_dedup_statement
from financetracker.domain.operations import (
    COMMISSION_OPERATION_TYPES, COUPON_TYPES, DEPOSIT_OPERATION_TYPES,
    DIVIDEND_TYPES, EXECUTED_OPERATION_STATE, IIS_TAX_DEDUCTION_CATEGORY,
    INCOME_TAX_OPERATION_TYPES, WITHDRAWAL_OPERATION_TYPES,
)


class CurrencyAggregationError(RuntimeError):
    """Raised when nominal values would otherwise be added across currencies."""


def _selected_currency(currency: str | None) -> str | None:
    return (currency or "").strip().upper() or None


def _currency_filter() -> str:
    return """UPPER(COALESCE(currency, '')) = COALESCE(:currency, (
        SELECT UPPER(ps.currency) FROM portfolio_snapshots ps WHERE ps.account_id = :account_id
        ORDER BY ps.snapshot_date DESC, ps.snapshot_at DESC, ps.id DESC LIMIT 1))"""


def _with_currency_filter(sql: str) -> str:
    return sql.replace("{currency_filter}", _currency_filter())


def get_net_external_contributions(
    session, account_id: str, currency: str | None = None, *, through: datetime | None = None,
) -> float:
    return get_net_external_flow_for_period(
        session, account_id, datetime.min.replace(tzinfo=timezone.utc),
        through + timedelta(microseconds=1) if through else datetime.max.replace(tzinfo=timezone.utc),
        currency=currency,
    )


def get_deposits_for_period(session, account_id: str, start_dt: datetime, end_dt: datetime, operation_types: tuple[str, ...] = DEPOSIT_OPERATION_TYPES, currency: str | None = None) -> float:
    sql = _with_currency_filter("""
        SELECT COALESCE(SUM(amount), 0) FROM operations_dedup
        WHERE account_id = :account_id AND date >= :start_dt AND date < :end_dt AND operation_type IN :operation_types
          AND COALESCE(cashflow_category, '') <> :deduction_category AND state = :executed_state AND {currency_filter}
    """)
    row = session.execute(operations_dedup_statement(sql).bindparams(bindparam("operation_types", expanding=True)),
        {"account_id": account_id, "start_dt": start_dt, "end_dt": end_dt, "operation_types": operation_types, "deduction_category": IIS_TAX_DEDUCTION_CATEGORY, "executed_state": EXECUTED_OPERATION_STATE, "currency": _selected_currency(currency)}).scalar_one()
    return float(row or 0)


def get_iis_tax_deductions_for_period(session, account_id: str, start_dt: datetime, end_dt: datetime, currency: str | None = None) -> Decimal:
    sql = _with_currency_filter("""
        SELECT COALESCE(SUM(ABS(amount)), 0) FROM operations_dedup
        WHERE account_id = :account_id AND date >= :start_dt AND date < :end_dt AND operation_type IN :deposit_types
          AND cashflow_category = :deduction_category AND state = :executed_state AND {currency_filter}
    """)
    row = session.execute(operations_dedup_statement(sql).bindparams(bindparam("deposit_types", expanding=True)),
        {"account_id": account_id, "start_dt": start_dt, "end_dt": end_dt, "deposit_types": DEPOSIT_OPERATION_TYPES, "deduction_category": IIS_TAX_DEDUCTION_CATEGORY, "executed_state": EXECUTED_OPERATION_STATE, "currency": _selected_currency(currency)}).scalar_one()
    return Decimal(row or 0)


def get_net_external_flow_for_period(session, account_id: str, start_dt: datetime, end_dt: datetime, currency: str | None = None) -> float:
    sql = _with_currency_filter("""
        SELECT COALESCE(SUM(CASE WHEN operation_type IN :deposit_types
          AND COALESCE(cashflow_category, '') <> :deduction_category THEN ABS(amount)
          WHEN operation_type IN :withdrawal_types THEN -ABS(amount) ELSE 0 END), 0)
        FROM operations_dedup WHERE account_id = :account_id AND date >= :start_dt AND date < :end_dt
          AND operation_type IN :operation_types AND state = :executed_state AND {currency_filter}
    """)
    row = session.execute(operations_dedup_statement(sql).bindparams(bindparam("deposit_types", expanding=True), bindparam("withdrawal_types", expanding=True), bindparam("operation_types", expanding=True)),
        {"account_id": account_id, "start_dt": start_dt, "end_dt": end_dt, "deposit_types": DEPOSIT_OPERATION_TYPES, "withdrawal_types": WITHDRAWAL_OPERATION_TYPES, "operation_types": DEPOSIT_OPERATION_TYPES + WITHDRAWAL_OPERATION_TYPES, "deduction_category": IIS_TAX_DEDUCTION_CATEGORY, "executed_state": EXECUTED_OPERATION_STATE, "currency": _selected_currency(currency)}).scalar_one()
    return float(row or 0)


def _income_params(account_id, start_date, end_date):
    return {
        "account_id": account_id, "start_date": start_date, "end_date": end_date,
        "executed_state": EXECUTED_OPERATION_STATE,
        "coupons": COUPON_TYPES, "dividends": DIVIDEND_TYPES,
    }


def _income_query(sql):
    return operations_dedup_statement(sql).bindparams(
        bindparam("coupons", expanding=True), bindparam("dividends", expanding=True),
    )


def get_income_for_period(db, account_id: str, start_date, end_date, currency: str | None = None) -> tuple[Decimal, Decimal]:
    # Signed payment and tax legs belong to their own posting dates. A tax does
    # not need a matching same-day income notification to count in the period.
    sql = _with_currency_filter("""
        SELECT UPPER(currency) AS currency,
            SUM(CASE WHEN operation_type IN :coupons THEN amount ELSE 0 END) AS coupons,
            SUM(CASE WHEN operation_type IN :dividends THEN amount ELSE 0 END) AS dividends
        FROM operations_dedup
        WHERE account_id = :account_id AND date BETWEEN :start_date AND :end_date
          AND state = :executed_state AND {currency_filter}
          AND (operation_type IN :coupons OR operation_type IN :dividends)
        GROUP BY UPPER(currency)
    """)
    params = _income_params(account_id, start_date, end_date)
    rows = db.execute(_income_query(sql), dict(params, currency=_selected_currency(currency))).mappings().all()
    if not rows:
        return Decimal("0"), Decimal("0")
    if len(rows) != 1 or rows[0]["currency"] in ("UNKNOWN", ""):
        raise CurrencyAggregationError("Income requires one known nominal currency")
    return Decimal(rows[0]["coupons"] or 0), Decimal(rows[0]["dividends"] or 0)


def get_income_currency_breakdown_for_period(db, account_id, start_date, end_date, *, zone):
    if not isinstance(start_date, datetime):
        start_date, end_exclusive = local_civil_bounds_to_utc(start_date, end_date + timedelta(days=1), zone)
        end_date = end_exclusive - timedelta(microseconds=1)
    query = _income_query("""
        SELECT COALESCE(NULLIF(UPPER(currency), ''), 'UNKNOWN') AS currency,
            SUM(CASE WHEN operation_type IN :coupons THEN amount ELSE 0 END) AS coupons,
            SUM(CASE WHEN operation_type IN :dividends THEN amount ELSE 0 END) AS dividends,
            SUM(CASE WHEN operation_type IN :taxes AND amount < 0 THEN -amount ELSE 0 END) AS taxes,
            SUM(CASE WHEN operation_type IN :taxes AND amount > 0 THEN amount ELSE 0 END) AS tax_refunds
        FROM operations_dedup
        WHERE account_id = :account_id AND date BETWEEN :start_date AND :end_date
          AND state = :executed_state
          AND (operation_type IN :coupons OR operation_type IN :dividends OR operation_type IN :taxes)
        GROUP BY 1 ORDER BY 1
    """).bindparams(bindparam("taxes", expanding=True))
    params = _income_params(account_id, start_date, end_date)
    return [dict(row) for row in db.execute(query, dict(params, taxes=INCOME_TAX_OPERATION_TYPES)).mappings()]


def _tax_total(db, account_id, start_date, end_date, currency, *, refunds: bool) -> Decimal:
    sql = _with_currency_filter("""
        SELECT COALESCE(SUM(ABS(amount)), 0) FROM operations_dedup
        WHERE account_id = :account_id AND date BETWEEN :start_date AND :end_date
          AND operation_type IN :operation_types AND state = :executed_state AND {currency_filter}
          AND (amount > 0) = :refunds
    """)
    query = operations_dedup_statement(sql).bindparams(bindparam("operation_types", expanding=True))
    return Decimal(db.execute(query, {
        "account_id": account_id, "start_date": start_date, "end_date": end_date,
        "currency": _selected_currency(currency), "operation_types": INCOME_TAX_OPERATION_TYPES,
        "executed_state": EXECUTED_OPERATION_STATE, "refunds": refunds,
    }).scalar_one() or 0)


def get_commissions_for_period(db, account_id: str, start_date, end_date, currency: str | None = None) -> Decimal:
    sql = _with_currency_filter("""SELECT COALESCE(SUM(amount), 0) FROM operations_dedup
        WHERE account_id = :account_id AND date >= :start_date AND date <= :end_date AND operation_type IN :operation_types
          AND state = :executed_state AND {currency_filter}""")
    row = db.execute(operations_dedup_statement(sql).bindparams(bindparam("operation_types", expanding=True)), {"account_id": account_id, "start_date": start_date, "end_date": end_date, "operation_types": COMMISSION_OPERATION_TYPES, "executed_state": EXECUTED_OPERATION_STATE, "currency": _selected_currency(currency)}).scalar_one()
    return abs(Decimal(row or 0))


def get_taxes_for_period(db, account_id: str, start_date, end_date, currency: str | None = None) -> Decimal:
    return _tax_total(db, account_id, start_date, end_date, currency, refunds=False)


def get_tax_refunds_for_period(db, account_id: str, start_date, end_date, currency: str | None = None) -> Decimal:
    return _tax_total(db, account_id, start_date, end_date, currency, refunds=True)


def get_external_cashflows_raw(
    session, account_id: str, currency: str | None = None, *,
    after: datetime | None = None, through: datetime | None = None,
):
    sql = _with_currency_filter("""
        SELECT date, amount, currency, operation_type, cashflow_category
        FROM operations_dedup
        WHERE account_id = :account_id AND operation_type IN :operation_types
          AND state = :executed_state AND {currency_filter}
          AND date > :after AND date <= :through
        ORDER BY date ASC
    """)
    statement = operations_dedup_statement(sql).bindparams(bindparam("operation_types", expanding=True))
    return session.execute(statement, {
        "account_id": account_id, "operation_types": DEPOSIT_OPERATION_TYPES + WITHDRAWAL_OPERATION_TYPES,
        "executed_state": EXECUTED_OPERATION_STATE, "currency": _selected_currency(currency),
        "after": after or datetime.min.replace(tzinfo=timezone.utc),
        "through": through or datetime.max.replace(tzinfo=timezone.utc),
    }).mappings().all()
