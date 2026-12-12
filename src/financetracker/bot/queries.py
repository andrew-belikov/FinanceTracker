from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import bindparam, text

from financetracker.bot.runtime import (
    DEPOSIT_OPERATION_TYPES,
    EXECUTED_OPERATION_STATE,
    IIS_TAX_DEDUCTION_CATEGORY,
    TZ_NAME,
)
from financetracker.database.operations import operations_dedup_statement
from financetracker.bot.portfolio_repository import (  # noqa: F401
    get_last_snapshot_before_date,
    get_portfolio_timeseries,
    get_positions_diff_rows,
    get_positions_diff_snapshot_bounds,
)
from financetracker.bot.portfolio_repository import (  # noqa: F401
    get_daily_snapshot_rows,
    get_dataset_bounds,
    get_instrument_eod_rows,
    get_latest_snapshot_date,
    get_latest_snapshot_with_id,
    get_latest_snapshot_with_totals_before_date,
    get_latest_snapshots,
    get_month_snapshots,
    get_period_daily_snapshot_rows,
    get_period_snapshots,
    get_positions_for_snapshot,
)
from financetracker.bot.operations_repository import (  # noqa: F401
    compute_income_by_asset_net,
    compute_realized_by_asset,
    get_unrealized_at_period_end,
    get_year_financials_from_operations,
)
from financetracker.bot.dataset_repository import (  # noqa: F401
    get_asset_alias_rows,
    get_dataset_operations,
    get_income_events_for_period,
)
# Query and repository owner for chart and scheduling reads.
from financetracker.bot.reporting_account import resolve_reporting_account_id  # noqa: F401
# Compatibility re-exports for callers migrating to notification_repository.
from financetracker.bot.notification_repository import (  # noqa: F401
    bootstrap_invest_notifications,
    claim_daily_job_run,
    claim_notification_delivery,
    complete_daily_job_run,
    complete_notification_delivery,
    get_notification_delivery_status,
    get_pending_invest_notifications,
    get_unnotified_income_events,
    heartbeat_daily_job_run,
    mark_income_event_notified,
    mark_invest_notification_sent,
    mark_notification_delivery_uncertain,
    notification_deliveries_complete,
    release_daily_job_run,
    release_notification_delivery,
    set_iis_tax_deduction_category,
)


from financetracker.bot.financials_repository import (  # noqa: F401
    CurrencyAggregationError, get_commissions_for_period, get_deposits_for_period,
    get_iis_tax_deductions_for_period, get_income_currency_breakdown_for_period,
    get_income_for_period, get_net_external_contributions, get_net_external_flow_for_period,
    get_tax_refunds_for_period, get_taxes_for_period,
)
from financetracker.bot.portfolio_repository import (  # noqa: F401
    get_snapshot_for_date, get_max_snapshot_before_date,
)


def get_deposits_by_date(
    session,
    account_id: str,
    operation_types: tuple[str, ...] = DEPOSIT_OPERATION_TYPES,
):
    rows = (
        session.execute(
            operations_dedup_statement(
                """
        SELECT (date AT TIME ZONE :timezone)::date AS d, SUM(amount) AS s
        FROM operations_dedup
        WHERE account_id = :account_id
          AND operation_type IN :operation_types
          AND COALESCE(cashflow_category, '') <> :deduction_category
          AND state = :executed_state
          AND UPPER(currency) = 'RUB'
        GROUP BY (date AT TIME ZONE :timezone)::date
        ORDER BY d ASC
        """
            ).bindparams(bindparam("operation_types", expanding=True)),
            {
                "account_id": account_id,
                "operation_types": operation_types,
                "deduction_category": IIS_TAX_DEDUCTION_CATEGORY,
                "executed_state": EXECUTED_OPERATION_STATE,
                "timezone": TZ_NAME,
            },
        )
        .mappings()
        .all()
    )
    return rows


def get_iis_tax_deductions_by_date(session, account_id: str):
    return (
        session.execute(
            operations_dedup_statement(
                """
                SELECT (date AT TIME ZONE :timezone)::date AS d, SUM(ABS(amount)) AS s
                FROM operations_dedup
                WHERE account_id = :account_id
                  AND operation_type IN :operation_types
                  AND cashflow_category = :deduction_category
                  AND state = :executed_state
                  AND UPPER(currency) = 'RUB'
                GROUP BY (date AT TIME ZONE :timezone)::date
                ORDER BY d ASC
                """
            ).bindparams(bindparam("operation_types", expanding=True)),
            {
                "account_id": account_id,
                "operation_types": DEPOSIT_OPERATION_TYPES,
                "deduction_category": IIS_TAX_DEDUCTION_CATEGORY,
                "executed_state": EXECUTED_OPERATION_STATE,
                "timezone": TZ_NAME,
            },
        )
        .mappings()
        .all()
    )



def get_monthly_portfolio_values(
    session,
    account_id: str,
    from_date: date,
    to_date: date,
    is_ytd: bool,
):
    rows = (
        session.execute(
            text(
                """
                SELECT month_start, snapshot_at, total_value
                FROM (
                    SELECT
                        date_trunc('month', snapshot_date)::date AS month_start,
                        snapshot_at, CASE WHEN UPPER(currency) = 'RUB' THEN total_value END AS total_value,
                        ROW_NUMBER() OVER (
                            PARTITION BY date_trunc('month', snapshot_date)
                            ORDER BY snapshot_date DESC, snapshot_at DESC
                        ) AS rn
                    FROM portfolio_snapshots
                    WHERE account_id = :account_id
                      AND snapshot_date >= :from_date
                      AND snapshot_date < :to_date
                ) month_snaps
                WHERE rn = 1
                ORDER BY month_start ASC
                """
            ),
            {
                "account_id": account_id,
                "from_date": from_date,
                "to_date": to_date,
            },
        )
        .mappings()
        .all()
    )
    return rows


def get_monthly_deposits(session, account_id: str, from_dt: datetime, to_dt: datetime):
    rows = (
        session.execute(
            operations_dedup_statement(
                """
                SELECT
                    date_trunc('month', date AT TIME ZONE :timezone)::date AS month_start,
                    SUM(amount) AS amount
                FROM operations_dedup
                WHERE account_id = :account_id
                  AND date >= :from_dt
                  AND date < :to_dt
                  AND state = :executed_state
                  AND operation_type = 'OPERATION_TYPE_INPUT'
                  AND COALESCE(cashflow_category, '') <> :deduction_category
                  AND UPPER(currency) = 'RUB'
                GROUP BY month_start
                ORDER BY month_start ASC
                """
            ),
            {
                "account_id": account_id,
                "from_dt": from_dt,
                "to_dt": to_dt,
                "executed_state": EXECUTED_OPERATION_STATE,
                "deduction_category": IIS_TAX_DEDUCTION_CATEGORY,
                "timezone": TZ_NAME,
            },
        )
        .mappings()
        .all()
    )
    return rows


def get_monthly_iis_tax_deductions(
    session,
    account_id: str,
    from_dt: datetime,
    to_dt: datetime,
):
    return (
        session.execute(
            operations_dedup_statement(
                """
                SELECT
                    date_trunc('month', date AT TIME ZONE :timezone)::date AS month_start,
                    SUM(ABS(amount)) AS amount
                FROM operations_dedup
                WHERE account_id = :account_id
                  AND date >= :from_dt
                  AND date < :to_dt
                  AND state = :executed_state
                  AND operation_type = 'OPERATION_TYPE_INPUT'
                  AND cashflow_category = :deduction_category
                  AND UPPER(currency) = 'RUB'
                GROUP BY month_start
                ORDER BY month_start ASC
                """
            ),
            {
                "account_id": account_id,
                "from_dt": from_dt,
                "to_dt": to_dt,
                "executed_state": EXECUTED_OPERATION_STATE,
                "deduction_category": IIS_TAX_DEDUCTION_CATEGORY,
                "timezone": TZ_NAME,
            },
        )
        .mappings()
        .all()
    )


def get_first_snapshot_in_period(session, account_id: str, from_date: date, to_date: date):
    return (
        session.execute(
            text(
                """
                SELECT snapshot_date, snapshot_at, currency, total_value
                FROM portfolio_snapshots
                WHERE account_id = :account_id
                  AND snapshot_date >= :from_date
                  AND snapshot_date < :to_date
                ORDER BY snapshot_date ASC, snapshot_at ASC
                LIMIT 1
                """
            ),
            {"account_id": account_id, "from_date": from_date, "to_date": to_date},
        )
        .mappings()
        .first()
    )
