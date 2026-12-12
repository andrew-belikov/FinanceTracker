from __future__ import annotations

from datetime import datetime  # noqa: F401

from financetracker.domain.assets import build_logical_asset_id  # noqa: F401
from financetracker.bot.runtime import TZ, db_session  # noqa: F401


# Compatibility facade for existing bot callers. Owner modules must not import this module.
from financetracker.bot.payout_service import (  # noqa: F401
    render_payout_calendar_text,
    build_payout_calendar_text_for_account,
)
from financetracker.bot.performance_service import (  # noqa: F401
    append_tax_refund_line,
    append_income_currency_breakdown,
    render_twr_summary_text,
    build_net_external_flow_by_day,
    compute_twr_timeseries,
    build_xirr_external_cashflows,
    compute_portfolio_xirr_and_run_rate,
)
from financetracker.bot.rebalance_service import (  # noqa: F401
    format_decimal_number,
    format_decimal_pct,
    format_decimal_pp,
    format_rebalance_weight,
    format_human_date_ru,
    parse_rebalance_targets_args,
    get_rebalance_targets,
    replace_rebalance_targets,
    get_latest_rebalance_snapshot,
    _build_rebalance_diff_lines,
    _build_out_of_model_lines,
    build_targets_text_for_account,
    build_rebalance_text_for_account,
    build_invest_text_for_account,
)
from financetracker.bot.summary_service import (  # noqa: F401
    build_help_text,
    compute_positions_diff_lines,
    compute_positions_diff_grouped,
    build_today_summary,
    build_week_summary,
    build_month_summary,
    build_structure_text,
)
from financetracker.bot.year_summary_service import (  # noqa: F401
    get_year_period,
    _format_asset_lines,
    build_year_summary,
)
from financetracker.bot.alerts_service import (  # noqa: F401
    build_triggers_messages,
    _format_alert_date,
    build_yesterday_peak_alert_message,
)

from financetracker.bot.alerts_service import get_max_snapshot_before_date, get_snapshot_for_date  # noqa: F401
from financetracker.bot.payout_service import PAYOUT_CALENDAR_MAX_LISTED_EVENTS  # noqa: F401
from financetracker.bot.year_summary_service import YEAR_REPORT_TOP_N  # noqa: F401
from financetracker.bot.portfolio_repository import (  # noqa: F401
    get_latest_snapshot_with_id, get_latest_snapshots, get_month_snapshots, get_positions_for_snapshot,
    get_last_snapshot_before_date,
)
from financetracker.bot.reporting_account import resolve_reporting_account_id  # noqa: F401
from financetracker.bot.financials_repository import (  # noqa: F401
    get_commissions_for_period, get_deposits_for_period, get_income_currency_breakdown_for_period,
    get_income_for_period, get_iis_tax_deductions_for_period, get_net_external_contributions,
    get_net_external_flow_for_period, get_taxes_for_period, get_tax_refunds_for_period,
)
from financetracker.bot.summary_service import PHRASES_AHEAD, PHRASES_BEHIND, PHRASES_ON_TRACK  # noqa: F401
