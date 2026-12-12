import unittest
from contextlib import ExitStack, contextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest import mock

from sqlalchemy.exc import ProgrammingError

PROJECT_ROOT = Path(__file__).resolve().parents[1]



from financetracker.reporting import report_payload  # noqa: E402
from financetracker.bot import financials_repository, dataset_repository  # noqa: E402
from financetracker.bot import summary_service as services  # noqa: E402


BREAKDOWN = [
    {
        "currency": "RUB",
        "coupons": Decimal("87"),
        "dividends": Decimal("0"),
        "taxes": Decimal("13"),
        "tax_refunds": Decimal("3"),
    },
    {
        "currency": "UNKNOWN",
        "coupons": Decimal("2"),
        "dividends": Decimal("0"),
        "taxes": Decimal("0"),
        "tax_refunds": Decimal("0"),
    },
    {
        "currency": "USD",
        "coupons": Decimal("9"),
        "dividends": Decimal("4"),
        "taxes": Decimal("1"),
        "tax_refunds": Decimal("2"),
    },
]


@contextmanager
def fake_db_session():
    yield object()


class FixedDateTime(datetime):
    @classmethod
    def now(cls, tz=None):
        value = cls(2026, 4, 15, 12, tzinfo=timezone.utc)
        return value.astimezone(tz) if tz is not None else value.replace(tzinfo=None)


class CurrencySummaryDisplayTests(unittest.TestCase):
    def _common_patches(self):
        return (
            mock.patch.object(services, "datetime", FixedDateTime),
            mock.patch.object(services, "db_session", fake_db_session),
            mock.patch.object(services, "resolve_reporting_account_id", return_value="acc"),
            mock.patch.object(services, "get_income_for_period", return_value=(Decimal("87"), Decimal("0"))),
            mock.patch.object(
                services,
                "get_income_currency_breakdown_for_period",
                return_value=BREAKDOWN,
                create=True,
            ),
            mock.patch.object(services, "get_iis_tax_deductions_for_period", return_value=Decimal("0")),
            mock.patch.object(services, "get_commissions_for_period", return_value=Decimal("0")),
            mock.patch.object(services, "get_taxes_for_period", return_value=Decimal("13")),
            mock.patch.object(services, "get_tax_refunds_for_period", return_value=Decimal("3")),
            mock.patch.object(services, "get_deposits_for_period", return_value=0.0),
            mock.patch.object(services, "get_net_external_flow_for_period", return_value=0.0),
        )

    def _assert_breakdown_visible(self, text_value):
        self.assertIn("RUB", text_value)
        self.assertIn("87", text_value)
        self.assertIn("USD", text_value)
        self.assertIn("9", text_value)
        self.assertIn("налог", text_value.lower())
        self.assertIn("возврат", text_value.lower())
        self.assertIn("UNKNOWN", text_value)
        self.assertIn("не включена", text_value.lower())

    def test_month_separates_calendar_turnover_and_timestamped_pnl(self):
        start = {"id": 10, "total_value": 1000, "snapshot_at": datetime(2026, 3, 31, 18, tzinfo=timezone.utc), "currency": "RUB"}
        end = {"id": 12, "total_value": 1100, "snapshot_at": datetime(2026, 4, 1, 18, tzinfo=timezone.utc), "currency": "RUB"}
        with ExitStack() as stack:
            for patcher in self._common_patches():
                stack.enter_context(patcher)
            stack.enter_context(mock.patch.object(services, "get_positions_for_snapshot", return_value=[]))
            stack.enter_context(mock.patch.object(services, "get_deposits_for_period", return_value=500))
            flows = stack.enter_context(mock.patch.object(services, "get_net_external_flow_for_period", side_effect=[500, 0, 500, 500]))
            snapshots = stack.enter_context(mock.patch.object(services, "get_month_snapshots", return_value=(start, end)))
            text = services.build_month_summary()
            self.assertIn("100 ₽", text)
            self.assertIn("01.04.2026", text)
            self.assertIn("календарный месяц 500 ₽", text)
            self.assertNotIn("-400 ₽", text)
            self.assertEqual(flows.call_args.args[2:], (start["snapshot_at"].replace(microsecond=1),
                                                       end["snapshot_at"].replace(microsecond=1)))
            for invalid in (None, {**end, "total_value": None}):
                snapshots.return_value = (start, invalid)
                self.assertIn("Недостаточно сопоставимых оценок", services.build_month_summary())

    def test_week_month_show_each_income_currency_and_unknown_warning(self):
        builders = (
            (
                services.build_week_summary,
                (
                    mock.patch.object(
                        services,
                        "get_latest_snapshot_with_id",
                        return_value={"id": 1, "snapshot_date": date(2026, 4, 15), "total_value": 1000, "currency": "RUB"},
                    ),
                    mock.patch.object(services, "get_last_snapshot_before_date", return_value=None),
                ),
            ),
            (
                services.build_month_summary,
                (
                    mock.patch.object(
                        services,
                        "get_month_snapshots",
                        return_value=(None, {"id": 1, "snapshot_date": date(2026, 4, 15), "total_value": 1000, "currency": "RUB"}),
                    ),
                    mock.patch.object(services, "get_positions_for_snapshot", return_value=[]),
                    mock.patch.object(services, "compute_positions_diff_lines", return_value=[]),
                ),
            ),
        )

        for builder, specific_patches in builders:
            with self.subTest(builder.__name__), ExitStack() as stack:
                for patcher in self._common_patches() + specific_patches:
                    stack.enter_context(patcher)
                self._assert_breakdown_visible(builder())


class CurrencyReportFactsTests(unittest.TestCase):
    def test_report_payload_and_ai_keep_currency_breakdown(self):
        payload = {
            "summary_metrics": {
                "deposits": "0",
                "withdrawals": "0",
                "income_net": "87",
                "iis_tax_deduction_income": "0",
                "total_income_net": "87",
                "commissions": "0",
                "taxes": "13",
                "tax_refunds": "3",
            },
            "income_by_currency": [
                {key: str(value) if isinstance(value, Decimal) else value for key, value in row.items()}
                for row in BREAKDOWN
            ],
            "operations_top": [],
        }

        facts = report_payload._build_cashflow_facts(payload)

        self.assertEqual([row["currency"] for row in facts["income_by_currency"]], ["RUB", "UNKNOWN", "USD"])
        self.assertEqual(facts["income_by_currency"][2]["coupons"], "9.00 USD")
        self.assertEqual(facts["income_by_currency"][2]["taxes"], "1.00 USD")
        self.assertEqual(facts["income_by_currency"][2]["tax_refunds"], "2.00 USD")
        self.assertTrue(facts["unknown_income_currency_warning"])


class _UndefinedTableError(Exception):
    pgcode = "42P01"


class _MissingIncomeDb:
    def __init__(self):
        self.calls = 0
        self.savepoints = 0

    @contextmanager
    def begin_nested(self):
        self.savepoints += 1
        yield

    def execute(self, *_args, **_kwargs):
        self.calls += 1
        if self.calls == 1:
            raise ProgrammingError("select income_events", {}, _UndefinedTableError())
        raise AssertionError("query must fail closed")


class CurrencyBreakdownQueryTests(unittest.TestCase):
    def test_income_taxes_and_refunds_stay_separate_by_nominal_currency(self):
        from sqlalchemy import create_engine
        from sqlalchemy.orm import Session
        from financetracker.database.models import Operation
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        Operation.__table__.create(engine)
        with Session(engine) as session:
            for i, (cur, kind, value) in enumerate([
                ("RUB", "COUPON", 100), ("RUB", "BOND_TAX", -13),
                ("USD", "COUPON", 10), ("USD", "BOND_TAX", -1), ("USD", "TAX", 2),
                ("UNKNOWN", "TAX", -5), ("UNKNOWN", "TAX", 7),
            ], 1):
                session.add(Operation(
                    id=i, operation_id=str(i), account_id="acc", amount=value, currency=cur,
                    operation_type="OPERATION_TYPE_" + kind, state="OPERATION_STATE_EXECUTED",
                    date=datetime(2026, 4, i),
                ))
            session.flush()
            rows = financials_repository.get_income_currency_breakdown_for_period(
                session, "acc", datetime(2026, 4, 1), datetime(2026, 5, 1),
            )

        self.assertEqual([row["currency"] for row in rows], ["RUB", "UNKNOWN", "USD"])
        self.assertEqual(rows[0]["coupons"], Decimal("87"))
        self.assertEqual(rows[0]["taxes"], Decimal("13"))
        self.assertEqual(rows[1]["taxes"], Decimal("5"))
        self.assertEqual(rows[1]["tax_refunds"], Decimal("7"))
        self.assertEqual(rows[2]["coupons"], Decimal("9"))
        self.assertEqual(rows[2]["tax_refunds"], Decimal("2"))

    def test_missing_required_income_table_fails_closed(self):
        db = _MissingIncomeDb()

        with self.assertRaises(ProgrammingError):
            dataset_repository.get_income_events_for_period(
                db,
                "acc",
                datetime(2026, 4, 1),
                datetime(2026, 5, 1),
            )

        self.assertEqual(db.savepoints, 1)
        self.assertEqual(db.calls, 1)


if __name__ == "__main__":
    unittest.main()
