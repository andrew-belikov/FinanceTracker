"""Shared realized, open and cash income amounts by instrument."""
from datetime import datetime, timedelta
from decimal import Decimal

from sqlalchemy import bindparam, text

from financetracker.common.time_utils import utc_to_local_date
from financetracker.database.operations import operations_dedup_statement
from financetracker.domain.operations import EXECUTED_OPERATION_STATE, COUPON_TYPES, DIVIDEND_TYPES


def compute_realized_by_asset(session, account_id: str, start_dt: datetime, end_dt: datetime, *, currency: str = "RUB") -> tuple[list[dict], Decimal]:
    rows = (
        session.execute(
            operations_dedup_statement(
                """
                SELECT
                    od.figi,
                    COALESCE(NULLIF(MAX(NULLIF(od.name, '')), ''), NULLIF(MAX(NULLIF(i.name, '')), ''), od.figi) AS name,
                    COALESCE(NULLIF(MAX(NULLIF(i.ticker, '')), ''), '') AS ticker,
                    COALESCE(SUM(COALESCE(od.yield, 0) + COALESCE(od.commission, 0)), 0) AS amount
                FROM operations_dedup od
                LEFT JOIN instruments i ON i.figi = od.figi
                WHERE od.account_id = :account_id
                  AND od.date >= :start_dt
                  AND od.date < :end_dt
                  AND od.state = :executed_state
                  AND od.operation_type = 'OPERATION_TYPE_SELL'
                  AND od.figi IS NOT NULL
                  AND UPPER(od.currency) = :currency
                GROUP BY od.figi
                ORDER BY amount DESC
                """
            ),
            {
                "account_id": account_id, "currency": currency.upper(),
                "start_dt": start_dt,
                "end_dt": end_dt,
                "executed_state": EXECUTED_OPERATION_STATE,
            },
        )
        .mappings()
        .all()
    )

    parsed = []
    total = Decimal("0")
    for row in rows:
        amount = Decimal(row["amount"] or 0)
        total += amount
        parsed.append(
            {
                "figi": row["figi"],
                "name": row["name"] or row["figi"],
                "ticker": row["ticker"] or "",
                "amount": amount,
            }
        )
    return parsed, total


def compute_income_by_asset_net(session, account_id: str, start_dt: datetime, end_dt: datetime, *, currency: str = "RUB") -> tuple[list[dict], Decimal]:
    rows = (
        session.execute(
            operations_dedup_statement(
                """
                SELECT
                    od.figi,
                    COALESCE(NULLIF(MAX(NULLIF(od.name, '')), ''), NULLIF(MAX(NULLIF(i.name, '')), ''), od.figi) AS name,
                    COALESCE(NULLIF(MAX(NULLIF(i.ticker, '')), ''), '') AS ticker,
                    COALESCE(SUM(od.amount), 0) AS net_amount
                FROM operations_dedup od
                LEFT JOIN instruments i ON i.figi = od.figi
                WHERE od.account_id = :account_id
                  AND od.date >= :start_dt
                  AND od.date < :end_dt
                  AND od.state = :executed_state
                  AND od.operation_type IN :income_types
                  AND od.figi IS NOT NULL
                  AND UPPER(od.currency) = :currency
                GROUP BY od.figi
                ORDER BY net_amount DESC
                """
            ).bindparams(bindparam("income_types", expanding=True)),
            {
                "account_id": account_id, "currency": currency.upper(), "income_types": COUPON_TYPES + DIVIDEND_TYPES,
                "start_dt": start_dt,
                "end_dt": end_dt,
                "executed_state": EXECUTED_OPERATION_STATE,
            },
        )
        .mappings()
        .all()
    )

    parsed = []
    total = Decimal("0")
    for row in rows:
        amount = Decimal(row["net_amount"] or 0)
        total += amount
        parsed.append(
            {
                "figi": row["figi"],
                "name": row["name"] or row["figi"],
                "ticker": row["ticker"] or "",
                "amount": amount,
            }
        )
    return parsed, total


def get_unrealized_at_period_end(session, account_id: str, to_dt: datetime, *, zone) -> Decimal:
    to_date = utc_to_local_date(to_dt, zone) - timedelta(days=1)
    snap = (
        session.execute(
            text(
                """
                SELECT id, expected_yield, currency
                FROM portfolio_snapshots
                WHERE account_id = :account_id
                  AND snapshot_date <= :to_date
                ORDER BY snapshot_date DESC, snapshot_at DESC
                LIMIT 1
                """
            ),
            {"account_id": account_id, "to_date": to_date},
        )
        .mappings()
        .first()
    )
    if not snap or str(snap["currency"]).upper() != "RUB":
        return Decimal("0")

    positions_sum = session.execute(
        text(
            """
            SELECT SUM(expected_yield)
            FROM portfolio_positions
            WHERE snapshot_id = :sid AND UPPER(currency) = UPPER(:currency)
            """
        ),
        {"sid": snap["id"], "currency": snap["currency"]},
    ).scalar_one()

    if positions_sum is not None:
        return Decimal(positions_sum)

    snapshot_yield = snap.get("expected_yield")
    if snapshot_yield is None:
        return Decimal("0")
    return Decimal(snapshot_yield)
