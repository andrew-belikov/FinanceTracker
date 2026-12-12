"""PostgreSQL projections specific to the monthly report."""
from __future__ import annotations

import os
from decimal import Decimal
from functools import partial

from sqlalchemy import text

from financetracker.reporting.runtime import TZ, normalize_decimal
from financetracker.database.snapshots import (  # noqa: F401
    get_month_snapshots, get_period_daily_snapshot_rows, get_positions_for_snapshot,
    get_instrument_eod_rows, get_portfolio_timeseries as get_portfolio_timeseries_agg_by_date,
)
from financetracker.domain.performance import twr_at_snapshots
from financetracker.database import financials
from financetracker.database.financials import (  # noqa: F401
    CurrencyAggregationError, get_commissions_for_period, get_deposits_for_period,
    get_external_cashflows_raw, get_iis_tax_deductions_for_period, get_income_for_period,
    get_net_external_contributions, get_net_external_flow_for_period,
    get_tax_refunds_for_period, get_taxes_for_period,
)
from financetracker.database import asset_performance
from financetracker.database.asset_performance import compute_realized_by_asset, compute_income_by_asset_net  # noqa: F401
from financetracker.database.reporting_account import (  # noqa: F401
    normalize_reporting_account_id, choose_reporting_account_id, get_latest_snapshot_account_id,
)
from financetracker.database import dataset
from financetracker.database.dataset import get_asset_alias_rows, get_dataset_operations  # noqa: F401

TINKOFF_ACCOUNT_ID = os.getenv("TINKOFF_ACCOUNT_ID", "auto").strip()
REBALANCE_ASSET_CLASSES: tuple[str, ...] = ("stocks", "bonds", "etf", "currency")

get_income_events_for_period = partial(dataset.get_income_events_for_period, zone=TZ)
get_income_currency_breakdown_for_period = partial(
    financials.get_income_currency_breakdown_for_period, zone=TZ,
)
get_unrealized_at_period_end = partial(asset_performance.get_unrealized_at_period_end, zone=TZ)


def resolve_reporting_account_id(session) -> str | None:
    return choose_reporting_account_id(
        TINKOFF_ACCOUNT_ID,
        get_latest_snapshot_account_id(session),
    )

def get_rebalance_targets(
    session,
    account_id: str,
    asset_classes: tuple[str, ...] = REBALANCE_ASSET_CLASSES,
) -> dict[str, Decimal] | None:
    try:
        rows = (
            session.execute(
                text(
                    """
                    SELECT asset_class, target_weight_pct
                    FROM rebalance_targets
                    WHERE account_id = :account_id
                    """
                ),
                {"account_id": account_id},
            )
            .mappings()
            .all()
        )
    except Exception:
        raise

    if not rows:
        return {}

    targets = {asset_class: Decimal("0") for asset_class in asset_classes}
    for row in rows:
        asset_class = row["asset_class"]
        if asset_class in targets:
            targets[asset_class] = normalize_decimal(row["target_weight_pct"])
    return targets


def compute_twr_timeseries(session, account_id: str, external_flows: list[dict] | None = None):
    return twr_at_snapshots(
        get_portfolio_timeseries_agg_by_date(session, account_id),
        external_flows if external_flows is not None else get_external_cashflows_raw(session, account_id),
    )
