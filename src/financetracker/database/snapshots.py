"""Snapshot projections shared by the bot and monthly reporter."""
from datetime import date

from sqlalchemy import text


def get_month_snapshots(session, account_id: str, year: int, month: int):
    month_start = date(year, month, 1)
    if month == 12:
        next_month_start = date(year + 1, 1, 1)
    else:
        next_month_start = date(year, month + 1, 1)

    start_row = (
        session.execute(
            text(
                """
        SELECT id, snapshot_date, snapshot_at, total_value, currency
        FROM portfolio_snapshots
        WHERE account_id = :account_id
          AND snapshot_date < :start
        ORDER BY snapshot_date DESC, snapshot_at DESC
        LIMIT 1
        """
            ),
            {"account_id": account_id, "start": month_start, "end": next_month_start},
        )
        .mappings()
        .first()
    )

    end_row = (
        session.execute(
            text(
                """
        SELECT id, snapshot_date, snapshot_at, total_value, currency,
               total_shares, total_bonds, total_etf, total_currencies, total_futures
        FROM portfolio_snapshots
        WHERE account_id = :account_id
          AND snapshot_date >= :start
          AND snapshot_date < :end
        ORDER BY snapshot_date DESC, snapshot_at DESC
        LIMIT 1
        """
            ),
            {"account_id": account_id, "start": month_start, "end": next_month_start},
        )
        .mappings()
        .first()
    )

    return start_row, end_row


def get_period_daily_snapshot_rows(session, account_id: str, start_date: date, end_date_exclusive: date):
    rows = (
        session.execute(
            text(
                """
                SELECT
                    id,
                    snapshot_date,
                    snapshot_at,
                    currency,
                    total_value,
                    expected_yield,
                    expected_yield_pct
                FROM (
                    SELECT
                        id,
                        snapshot_date,
                        snapshot_at,
                        currency,
                        total_value,
                        expected_yield,
                        expected_yield_pct,
                        ROW_NUMBER() OVER (
                            PARTITION BY snapshot_date
                            ORDER BY snapshot_at DESC, id DESC
                        ) AS rn
                    FROM portfolio_snapshots
                    WHERE account_id = :account_id
                      AND snapshot_date >= :start_date
                      AND snapshot_date < :end_date_exclusive
                ) daily
                WHERE rn = 1
                ORDER BY snapshot_date ASC
                """
            ),
            {
                "account_id": account_id,
                "start_date": start_date,
                "end_date_exclusive": end_date_exclusive,
            },
        )
        .mappings()
        .all()
    )
    return rows


def get_positions_for_snapshot(session, snapshot_id: int):
    query = """
        SELECT
            figi,
            COALESCE(ticker, '') AS ticker,
            COALESCE(name, '')   AS name,
            instrument_uid,
            position_uid,
            asset_uid,
            instrument_type,
            quantity,
            currency,
            current_price,
            current_nkd,
            position_value,
            expected_yield,
            expected_yield_pct,
            weight_pct
        FROM portfolio_positions
        WHERE snapshot_id = :sid
        ORDER BY position_value DESC
    """
    return session.execute(text(query), {"sid": snapshot_id}).mappings().all()


def get_instrument_eod_rows(
    session,
    account_id: str,
    start_date: date,
    end_date_exclusive: date,
):
    query = """
        WITH daily_snapshots AS (
            SELECT
                id,
                snapshot_date,
                snapshot_at,
                ROW_NUMBER() OVER (
                    PARTITION BY snapshot_date
                    ORDER BY snapshot_at DESC, id DESC
                ) AS rn
            FROM portfolio_snapshots
            WHERE account_id = :account_id
              AND snapshot_date >= :start_date
              AND snapshot_date < :end_date_exclusive
        )
        SELECT
            ds.id AS snapshot_id,
            ds.snapshot_date,
            ds.snapshot_at,
            pp.figi,
            COALESCE(pp.ticker, '') AS ticker,
            COALESCE(pp.name, '') AS name,
            pp.instrument_uid,
            pp.position_uid,
            pp.asset_uid,
            pp.instrument_type,
            pp.quantity,
            pp.currency,
            pp.position_value,
            pp.expected_yield,
            pp.expected_yield_pct,
            pp.weight_pct
        FROM daily_snapshots ds
        JOIN portfolio_positions pp ON pp.snapshot_id = ds.id
        WHERE ds.rn = 1
        ORDER BY ds.snapshot_date ASC, pp.position_value DESC, COALESCE(pp.figi, '') ASC
    """
    params = {
        "account_id": account_id,
        "start_date": start_date,
        "end_date_exclusive": end_date_exclusive,
    }
    return session.execute(text(query), params).mappings().all()


def get_portfolio_timeseries(session, account_id: str):
    """Preserve gaps in RUB valuations so TWR cannot bridge a currency change."""
    return session.execute(
        text("""
            SELECT snapshot_date, snapshot_at,
                   CASE WHEN UPPER(TRIM(currency)) = 'RUB' THEN total_value END AS total_value
            FROM (
                SELECT snapshot_date, snapshot_at, total_value, currency,
                    ROW_NUMBER() OVER (PARTITION BY snapshot_date ORDER BY snapshot_at DESC, id DESC) AS rn
                FROM portfolio_snapshots WHERE account_id = :account_id
            ) daily WHERE rn = 1 ORDER BY snapshot_date ASC
        """),
        {"account_id": account_id},
    ).mappings().all()
