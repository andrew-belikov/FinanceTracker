"""Export queries bound to the bot reporting calendar."""
from functools import partial

from financetracker.bot.runtime import TZ
from financetracker.database import dataset
from financetracker.database.dataset import get_asset_alias_rows, get_dataset_operations  # noqa: F401

get_income_events_for_period = partial(dataset.get_income_events_for_period, zone=TZ)
