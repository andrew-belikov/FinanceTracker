import ast
import unittest
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from financetracker.domain.cashflows import (
    build_operation_cashflows_for_snapshot_interval,
    normalize_operation_currency,
    sum_decimal_values_for_snapshot_interval,
)
from financetracker.domain.performance import compute_cost_basis_pnl_pct


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SUMMARY_SERVICE_FILE = PROJECT_ROOT / "src" / "financetracker" / "bot" / "summary_service.py"
PAYLOAD_TIMESERIES_FILE = PROJECT_ROOT / "src" / "financetracker" / "reporting" / "payload_timeseries.py"


def load_function(file_path: Path, name: str, namespace: dict):
    module_ast = ast.parse(file_path.read_text(encoding="utf-8"), filename=str(file_path))
    for node in module_ast.body:
        if isinstance(node, ast.FunctionDef) and node.name == name:
            copied = deepcopy(node)
            copied.returns = None
            for arg in (*copied.args.args, *copied.args.kwonlyargs):
                arg.annotation = None
            exec(compile(ast.Module(body=[copied], type_ignores=[]), str(file_path), "exec"), namespace)
            return namespace[name]
    return None


def normalize_decimal(value):
    return Decimal(str(value or 0))


class DailyPortfolioResultTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        namespace = {
            "Decimal": Decimal,
            "date": date,
            "normalize_decimal": normalize_decimal,
            "to_iso_datetime": lambda value: value.isoformat() if value is not None else None,
        }
        namespace["sum_decimal_values_for_snapshot_interval"] = sum_decimal_values_for_snapshot_interval
        namespace["normalize_operation_currency"] = normalize_operation_currency
        namespace["build_operation_cashflows_for_snapshot_interval"] = build_operation_cashflows_for_snapshot_interval
        cls.build_rows = staticmethod(load_function(PAYLOAD_TIMESERIES_FILE, "build_timeseries_daily", namespace))
        cls.compute_period_pnl = staticmethod(load_function(PAYLOAD_TIMESERIES_FILE, "compute_period_pnl", namespace))

    def _day_result(
        self,
        *,
        end_value: str,
        deposit: str = "0",
        withdrawal: str = "0",
        income: str = "0",
        commission: str = "0",
        tax: str = "0",
    ) -> Decimal:
        first = date(2026, 4, 1)
        second = date(2026, 4, 2)
        rows = self.build_rows(
            [
                {"id": 1, "snapshot_date": first, "total_value": Decimal("100")},
                {"id": 2, "snapshot_date": second, "total_value": Decimal(end_value)},
            ],
            deposits_by_day={second: Decimal(deposit)},
            iis_tax_deductions_by_day={},
            withdrawals_by_day={second: Decimal(withdrawal)},
            income_net_by_day={second: Decimal(income)},
            commissions_by_day={second: Decimal(commission)},
            taxes_by_day={second: Decimal(tax)},
            income_tax_by_day={},
            twr_by_date={},
        )
        return rows[-1]["day_pnl"]

    def test_only_external_deposit_and_withdrawal_are_removed_from_value_change(self):
        cases = (
            ("deposit", {"end_value": "120", "deposit": "20"}, Decimal("0")),
            ("withdrawal", {"end_value": "80", "withdrawal": "20"}, Decimal("0")),
            ("dividend", {"end_value": "110", "income": "10"}, Decimal("10")),
            ("commission", {"end_value": "95", "commission": "5"}, Decimal("-5")),
            ("tax", {"end_value": "95", "tax": "5"}, Decimal("-5")),
        )
        for label, kwargs, expected in cases:
            with self.subTest(label=label):
                self.assertEqual(self._day_result(**kwargs), expected)

    def test_no_start_snapshot_fallback_subtracts_only_external_flow(self):
        first = date(2026, 4, 1)
        second = date(2026, 4, 2)
        daily_rows = self.build_rows(
            [
                {"id": 1, "snapshot_date": first, "total_value": Decimal("100")},
                {"id": 2, "snapshot_date": second, "total_value": Decimal("110")},
            ],
            deposits_by_day={},
            iis_tax_deductions_by_day={},
            withdrawals_by_day={},
            income_net_by_day={second: Decimal("10")},
            commissions_by_day={},
            taxes_by_day={},
            income_tax_by_day={},
            twr_by_date={},
        )
        pnl_abs, pnl_pct = self.compute_period_pnl(
            start_snapshot=None,
            end_value=Decimal("110"),
            start_value=Decimal("100"),
            net_external_flow=Decimal("0"),
            daily_rows=daily_rows,
        )

        self.assertEqual(pnl_abs, Decimal("10"))
        self.assertEqual(pnl_pct, Decimal("10"))

    def test_gap_day_deposit_is_assigned_to_next_snapshot_interval(self):
        first = date(2026, 4, 1)
        flow_day = date(2026, 4, 2)
        second = date(2026, 4, 3)
        daily_rows = self.build_rows(
            [
                {"id": 1, "snapshot_date": first, "total_value": Decimal("100")},
                {"id": 2, "snapshot_date": second, "total_value": Decimal("150")},
            ],
            deposits_by_day={flow_day: Decimal("50")},
            iis_tax_deductions_by_day={},
            withdrawals_by_day={},
            income_net_by_day={},
            commissions_by_day={},
            taxes_by_day={},
            income_tax_by_day={},
            twr_by_date={},
        )

        self.assertEqual(daily_rows[-1]["deposits"], Decimal("50"))
        self.assertEqual(daily_rows[-1]["day_pnl"], Decimal("0"))
        pnl_abs, pnl_pct = self.compute_period_pnl(
            start_snapshot=None,
            end_value=Decimal("150"),
            start_value=Decimal("100"),
            net_external_flow=Decimal("50"),
            daily_rows=daily_rows,
        )
        self.assertEqual((pnl_abs, pnl_pct), (Decimal("0"), Decimal("0")))

    def test_gap_day_iis_deduction_stays_in_result_for_no_start_fallback(self):
        first = date(2026, 4, 1)
        flow_day = date(2026, 4, 2)
        second = date(2026, 4, 3)
        daily_rows = self.build_rows(
            [
                {"id": 1, "snapshot_date": first, "total_value": Decimal("100")},
                {"id": 2, "snapshot_date": second, "total_value": Decimal("150")},
            ],
            deposits_by_day={},
            iis_tax_deductions_by_day={flow_day: Decimal("50")},
            withdrawals_by_day={},
            income_net_by_day={},
            commissions_by_day={},
            taxes_by_day={},
            income_tax_by_day={},
            twr_by_date={},
        )

        self.assertEqual(daily_rows[-1]["net_external_flow"], Decimal("0"))
        self.assertEqual(daily_rows[-1]["iis_tax_deduction_income"], Decimal("50"))
        self.assertEqual(daily_rows[-1]["day_pnl"], Decimal("50"))
        pnl_abs, pnl_pct = self.compute_period_pnl(
            start_snapshot=None,
            end_value=Decimal("150"),
            start_value=Decimal("100"),
            net_external_flow=Decimal("0"),
            daily_rows=daily_rows,
        )
        self.assertEqual((pnl_abs, pnl_pct), (Decimal("50"), Decimal("50")))

    def test_gap_day_foreign_deposit_does_not_neutralize_base_currency_pnl(self):
        first = date(2026, 4, 1)
        flow_day = date(2026, 4, 2)
        second = date(2026, 4, 3)
        daily_rows = self.build_rows(
            [
                {"id": 1, "snapshot_date": first, "total_value": Decimal("100"), "currency": "RUB"},
                {"id": 2, "snapshot_date": second, "total_value": Decimal("150"), "currency": "RUB"},
            ],
            deposits_by_day={},
            iis_tax_deductions_by_day={},
            withdrawals_by_day={},
            income_net_by_day={},
            commissions_by_day={},
            taxes_by_day={},
            income_tax_by_day={},
            twr_by_date={},
            base_currency="RUB",
            operation_cashflows_by_currency_day={
                "RUB": {"deposits": {flow_day: Decimal("50")}},
                "USD": {"deposits": {flow_day: Decimal("10")}},
                "UNKNOWN": {"withdrawals": {flow_day: Decimal("3")}},
            },
        )

        result = daily_rows[-1]
        self.assertEqual(result["deposits"], Decimal("50"))
        self.assertEqual(result["withdrawals"], Decimal("0"))
        self.assertEqual(result["day_pnl"], Decimal("0"))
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
                    "deposits": Decimal("0"),
                    "withdrawals": Decimal("3"),
                    "iis_tax_deduction_income": Decimal("0"),
                    "commissions": Decimal("0"),
                    "operation_taxes": Decimal("0"),
                    "operation_tax_refunds": Decimal("0"),
                    "net_external_flow": Decimal("-3"),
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
        first = date(2026, 4, 1)
        flow_day = date(2026, 4, 2)
        second = date(2026, 4, 3)
        result = self.build_rows(
            [
                {"id": 1, "snapshot_date": first, "total_value": Decimal("100"), "currency": "RUB"},
                {"id": 2, "snapshot_date": second, "total_value": Decimal("150"), "currency": "RUB"},
            ],
            deposits_by_day={},
            iis_tax_deductions_by_day={},
            withdrawals_by_day={},
            income_net_by_day={},
            commissions_by_day={},
            taxes_by_day={},
            income_tax_by_day={},
            twr_by_date={},
            base_currency="RUB",
            operation_cashflows_by_currency_day={
                "USD": {"deposits": {flow_day: Decimal("50")}},
            },
        )[-1]

        self.assertEqual(result["deposits"], Decimal("0"))
        self.assertEqual(result["net_external_flow"], Decimal("0"))
        self.assertEqual(result["day_pnl"], Decimal("50"))
        self.assertEqual(result["unsupported_operation_currencies"], ["USD"])


class StructurePnlDenominatorTests(unittest.TestCase):
    def _render(self, positions):
        @contextmanager
        def fake_db_session():
            yield object()

        namespace = {
            "db_session": fake_db_session,
            "resolve_reporting_account_id": lambda _session: "acc",
            "get_latest_snapshot_with_id": lambda _session, _account_id: {
                "id": 1,
                "snapshot_date": date(2026, 8, 13),
                "total_value": sum(float(row["position_value"]) for row in positions),
            },
            "get_positions_for_snapshot": lambda _session, _snapshot_id: positions,
            "instrument_type_to_group": lambda _value: "Акции",
            "fmt_rub": lambda value, precision=2: f"{float(value):.{precision}f}",
            "ACCOUNT_FRIENDLY_NAME": "Test",
            "REPORTING_ACCOUNT_UNAVAILABLE_TEXT": "unavailable",
        }
        namespace["compute_cost_basis_pnl_pct"] = compute_cost_basis_pnl_pct
        build_structure = load_function(SUMMARY_SERVICE_FILE, "build_structure_text", namespace)
        return build_structure()

    def test_one_position_uses_same_cost_basis_pct_at_every_level(self):
        text = self._render(
            [
                {
                    "instrument_type": "share",
                    "quantity": 1,
                    "current_price": 110,
                    "position_value": 110,
                    "expected_yield": 10,
                    "expected_yield_pct": 10,
                    "weight_pct": 100,
                    "ticker": "ONE",
                    "figi": "ONE",
                    "name": "One",
                }
            ]
        )

        self.assertEqual(text.count("(+10.0 %)"), 3)

    def test_multiple_positions_use_aggregated_cost_basis(self):
        text = self._render(
            [
                {
                    "instrument_type": "share", "quantity": 1, "current_price": 110,
                    "position_value": 110, "expected_yield": 10, "expected_yield_pct": 999,
                    "weight_pct": 65, "ticker": "ONE", "figi": "ONE", "name": "One",
                },
                {
                    "instrument_type": "share", "quantity": 1, "current_price": 60,
                    "position_value": 60, "expected_yield": 10, "expected_yield_pct": 999,
                    "weight_pct": 35, "ticker": "TWO", "figi": "TWO", "name": "Two",
                },
            ]
        )

        self.assertEqual(text.count("(+13.3 %)"), 2)
        self.assertNotIn("+999.0 %", text)


class TaxSignContractTests(unittest.TestCase):
    def setUp(self):
        from sqlalchemy import create_engine
        from sqlalchemy.orm import Session
        from financetracker.database.models import Operation, PortfolioSnapshot
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        for table in (Operation.__table__, PortfolioSnapshot.__table__):
            table.create(engine)
        self.db = Session(engine)
        self.addCleanup(self.db.close)
        for i, (kind, amount) in enumerate((
            ("COUPON", 100), ("BOND_TAX", -13), ("TAX", -5),
            ("BOND_TAX", 7), ("TAX_PROGRESSIVE", 3),
        ), start=1):
            self.db.add(Operation(
                id=i, operation_id=str(i), account_id="acc", currency="RUB",
                date=datetime(2026, 1, i), operation_type="OPERATION_TYPE_" + kind,
                state="OPERATION_STATE_EXECUTED", amount=amount,
            ))
        self.db.flush()

    def test_withholding_and_operation_tax_are_positive_expenses(self):
        from financetracker.bot import financials_repository
        from financetracker.reporting import repository
        for reader in (financials_repository, repository):
            args = (self.db, "acc", datetime(2026, 1, 1), datetime(2026, 1, 3, 23, 59), "RUB")
            self.assertEqual(reader.get_taxes_for_period(*args), Decimal("18"))
            self.assertEqual(reader.get_income_for_period(*args), (Decimal("87"), 0))

    def test_positive_tax_cashflow_is_reported_as_separate_refund(self):
        from financetracker.bot import financials_repository
        args = (self.db, "acc", datetime(2026, 1, 4), datetime(2026, 2, 1), "RUB")
        self.assertEqual(financials_repository.get_taxes_for_period(*args), 0)
        self.assertEqual(financials_repository.get_tax_refunds_for_period(*args), Decimal("10"))


if __name__ == "__main__":
    unittest.main()
