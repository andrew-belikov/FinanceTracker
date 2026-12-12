"""Read-only queries for dataset export and monthly reporting."""

from datetime import date, datetime, timedelta

from sqlalchemy import bindparam, text

from financetracker.common.time_utils import local_civil_bounds_to_utc
from financetracker.domain.operations import (
    COUPON_TYPES, DIVIDEND_TYPES, EXECUTED_OPERATION_STATE, INCOME_EVENT_TAX_OPERATION_TYPES,
)


def get_dataset_operations(session, account_id: str, start_dt: datetime, end_dt: datetime):
    return (
        session.execute(
            text(
                """
                SELECT operation_id, date, amount, currency, operation_type,
                       cashflow_category, state, instrument_uid, asset_uid, figi, name,
                       commission, yield, description, source, price, quantity
                FROM operations
                WHERE account_id = :account_id
                  AND date >= :start_dt
                  AND date < :end_dt
                  AND state = :executed_state
                ORDER BY date ASC, operation_id ASC NULLS LAST
                """
            ),
            {
                "account_id": account_id,
                "start_dt": start_dt,
                "end_dt": end_dt,
                "executed_state": EXECUTED_OPERATION_STATE,
            },
        )
        .mappings()
        .all()
    )


def get_asset_alias_rows(session):
    return (
        session.execute(
            text(
                """
                SELECT asset_uid, instrument_uid, figi, ticker, name,
                       first_seen_at, last_seen_at
                FROM asset_aliases
                ORDER BY last_seen_at DESC, id DESC
                """
            )
        )
        .mappings()
        .all()
    )


def get_income_events_for_period(session, account_id: str, start_date: date, end_date: date, *, zone):
    """Keep actual payment dates, including standalone withholdings and refunds."""
    start, end = local_civil_bounds_to_utc(start_date, end_date + timedelta(days=1), zone)
    statement = text("""
        WITH payments AS (
            SELECT (date AT TIME ZONE :zone)::date AS event_date,
                   CASE WHEN operation_type IN :coupons THEN 'coupon' ELSE 'dividend' END AS event_type,
                   COALESCE(NULLIF(UPPER(currency), ''), 'UNKNOWN') AS currency, figi,
                   SUM(CASE WHEN operation_type IN :taxes THEN 0 ELSE amount END) AS gross_amount,
                   SUM(CASE WHEN operation_type IN :taxes THEN amount ELSE 0 END) AS tax_amount,
                   SUM(CASE WHEN operation_type IN :taxes AND amount < 0 THEN -amount ELSE 0 END) AS withheld_amount,
                   SUM(CASE WHEN operation_type IN :taxes AND amount > 0 THEN amount ELSE 0 END) AS refund_amount,
                   SUM(amount) AS net_amount
            FROM operations
            WHERE account_id = :account_id AND date >= :start AND date < :end
              AND state = :executed AND (operation_type IN :coupons OR operation_type IN :dividends)
            GROUP BY 1, 2, 3, 4
        )
        SELECT p.*, COALESCE(i.ticker, '') AS ticker, COALESCE(i.name, p.figi, '') AS instrument_name,
               ie.net_yield_pct, COALESCE(ie.notified, false) AS notified
        FROM payments p
        LEFT JOIN instruments i ON i.figi = p.figi
        LEFT JOIN income_events ie ON ie.account_id = :account_id AND ie.figi = p.figi
             AND ie.currency = p.currency AND ie.event_type = p.event_type AND ie.event_date = p.event_date
        ORDER BY p.event_date, p.figi, p.event_type, p.currency
    """).bindparams(*(bindparam(name, expanding=True) for name in ("coupons", "dividends", "taxes")))
    with session.begin_nested():
        return session.execute(statement, {
            "account_id": account_id, "zone": str(zone), "start": start, "end": end,
            "coupons": COUPON_TYPES, "dividends": DIVIDEND_TYPES,
            "taxes": INCOME_EVENT_TAX_OPERATION_TYPES, "executed": EXECUTED_OPERATION_STATE,
        }).mappings().all()
