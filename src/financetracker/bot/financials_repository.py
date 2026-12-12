"""Bot-facing financial reads, using the configured local calendar."""
from functools import partial

from financetracker.bot.runtime import TZ
from financetracker.database import financials
from financetracker.database.financials import (  # noqa: F401
    CurrencyAggregationError, get_commissions_for_period, get_deposits_for_period,
    get_external_cashflows_raw, get_iis_tax_deductions_for_period, get_income_for_period,
    get_net_external_contributions, get_net_external_flow_for_period,
    get_tax_refunds_for_period, get_taxes_for_period,
)

get_income_currency_breakdown_for_period = partial(
    financials.get_income_currency_breakdown_for_period, zone=TZ,
)
