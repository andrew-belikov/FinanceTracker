import unittest
from unittest.mock import patch
from datetime import date, datetime, timezone
from decimal import Decimal

from financetracker.bot import dataset


class DatasetSnapshotIntervalTests(unittest.TestCase):
    def _build_export(self, operation_specs, *, end_value="150", at=None):
        first = date(2026, 4, 1)
        second = date(2026, 4, 3)
        daily_rows = [
            {
                "id": 1,
                "snapshot_date": first,
                "snapshot_at": datetime(2026, 4, 1, 18, tzinfo=timezone.utc),
                "total_value": Decimal("100"),
                "expected_yield": Decimal("0"),
                "expected_yield_pct": Decimal("0"),
            },
            {
                "id": 2,
                "snapshot_date": second,
                "snapshot_at": datetime(2026, 4, 3, 18, tzinfo=timezone.utc),
                "total_value": Decimal(end_value),
                "expected_yield": Decimal("0"),
                "expected_yield_pct": Decimal("0"),
            },
        ]
        operations = []
        for index, (currency, amount) in enumerate(operation_specs):
            operations.append(
                {
                    "operation_id": f"synthetic-deposit-{index}",
                    "date": at or datetime(2026, 4, 2, 10, tzinfo=timezone.utc),
                    "operation_type": "OPERATION_TYPE_INPUT",
                    "cashflow_category": None,
                    "state": "OPERATION_STATE_EXECUTED",
                    "instrument_uid": None,
                    "asset_uid": None,
                    "figi": None,
                    "name": "Synthetic deposit",
                    "amount": Decimal(amount),
                    "currency": currency,
                    "price": Decimal("0"),
                    "quantity": Decimal("0"),
                    "commission": Decimal("0"),
                    "yield": Decimal("0"),
                    "description": "synthetic",
                    "source": "test",
                }
            )
        latest = {**daily_rows[-1], "currency": "RUB"}

        with patch.multiple(
            dataset, resolve_reporting_account_id=lambda _: "test",
            get_dataset_bounds=lambda *_: {"min_date": first, "max_date": second},
            get_latest_snapshot_with_id=lambda *_: latest,
            get_daily_snapshot_rows=lambda *_: daily_rows,
            get_positions_for_snapshot=lambda *_: [],
            get_asset_alias_rows=lambda *_: [],
            get_dataset_operations=lambda *args, **kwargs: operations,
            get_income_events_for_period=lambda *_: [],
            compute_twr_timeseries=lambda *_: None,
        ):
            return dataset.build_dataset_export(object())

    def test_calendar_and_valuation_flows_use_different_cutoffs(self):
        for day, hour, expected in [(1, 19, 0), (3, 18, 0), (3, 19, 50)]:
            with self.subTest(day=day, hour=hour):
                result, rows, *_ = self._build_export(
                    [("RUB", "50")], at=datetime(2026, 4, day, hour, tzinfo=timezone.utc),
                )
                self.assertEqual(result["summary"]["deposits_total"], 50)
                self.assertEqual(result["summary"]["period_pnl_abs"], expected)
                self.assertEqual(rows[-1]["day_pnl"], expected)

    def test_gap_day_deposit_is_neutralized_in_daily_and_fallback_pnl(self):
        dataset, exported_daily, *_rest = self._build_export([("RUB", "50")])

        self.assertEqual(exported_daily[-1]["deposits"], Decimal("50"))
        self.assertEqual(exported_daily[-1]["day_pnl"], Decimal("0"))
        self.assertEqual(dataset["summary"]["period_external_cashflow"], Decimal("50"))
        self.assertEqual(dataset["summary"]["period_pnl_abs"], Decimal("0"))

    def test_mixed_currency_gap_deposits_stay_separate(self):
        dataset, exported_daily, *_rest = self._build_export(
            [("RUB", "50"), ("usd", "10"), (None, "3")]
        )

        result = exported_daily[-1]
        self.assertEqual(result["deposits"], Decimal("50"))
        self.assertEqual(result["day_pnl"], Decimal("0"))
        self.assertEqual(dataset["summary"]["period_external_cashflow"], Decimal("50"))
        self.assertEqual(dataset["summary"]["period_pnl_abs"], Decimal("0"))
        self.assertEqual(
            result["operation_cashflows_by_currency"],
            [
                {
                    "currency": "RUB",
                    "deposits": Decimal("50"),
                    "withdrawals": Decimal("0"),
                    "iis_tax_deduction_income": Decimal("0"),
                    "commissions": Decimal("0"),
                    "operation_taxes": Decimal("0"),
                    "operation_tax_refunds": Decimal("0"),
                    "net_external_flow": Decimal("50"),
                },
                {
                    "currency": "UNKNOWN",
                    "deposits": Decimal("3"),
                    "withdrawals": Decimal("0"),
                    "iis_tax_deduction_income": Decimal("0"),
                    "commissions": Decimal("0"),
                    "operation_taxes": Decimal("0"),
                    "operation_tax_refunds": Decimal("0"),
                    "net_external_flow": Decimal("3"),
                },
                {
                    "currency": "USD",
                    "deposits": Decimal("10"),
                    "withdrawals": Decimal("0"),
                    "iis_tax_deduction_income": Decimal("0"),
                    "commissions": Decimal("0"),
                    "operation_taxes": Decimal("0"),
                    "operation_tax_refunds": Decimal("0"),
                    "net_external_flow": Decimal("10"),
                },
            ],
        )
        self.assertEqual(result["unsupported_operation_currencies"], ["UNKNOWN", "USD"])

    def test_gap_day_usd_only_deposit_keeps_rub_performance(self):
        dataset, exported_daily, *_rest = self._build_export([("USD", "50")])

        result = exported_daily[-1]
        self.assertEqual(result["deposits"], Decimal("0"))
        self.assertEqual(result["net_external_flow"], Decimal("0"))
        self.assertEqual(result["day_pnl"], Decimal("50"))
        self.assertEqual(dataset["summary"]["period_external_cashflow"], Decimal("0"))
        self.assertEqual(dataset["summary"]["period_pnl_abs"], Decimal("50"))
        self.assertEqual(result["unsupported_operation_currencies"], ["USD"])


if __name__ == "__main__":
    unittest.main()
