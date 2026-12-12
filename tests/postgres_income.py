"""Broker fixtures through persisted facts, export and monthly reporting on PostgreSQL."""

from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo


_ACCOUNT = "synthetic-income"
_ZONE = ZoneInfo("Europe/Moscow")


def _at(day):
    return datetime.fromisoformat(day + "T12:00:00+00:00")


def _portfolio(total, *, price=100, currency="rub"):
    return {
        "totalAmountPortfolio": {"units": str(total), "currency": "rub"},
        "positions": [{
            "figi": "SYN", "instrumentUid": "synthetic-bond", "instrumentType": "bond",
            "quantity": {"units": "10"}, "expectedYield": {"units": "0"},
            "currentPrice": {"units": str(price), "currency": currency},
        }],
    }


def _capture(session, day, response):
    from financetracker.tracker.runtime import logger
    from financetracker.tracker.snapshot_sync import take_snapshot_for_account

    take_snapshot_for_account(
        session, {"id": _ACCOUNT},
        api_get_portfolio=lambda _: response,
        api_get_instrument_by_figi=lambda _: {"name": "Synthetic", "ticker": "SYN"},
        utc_now=lambda: _at(day), local_today=lambda: date.fromisoformat(day),
        portfolio_currency="RUB", logger=logger, should_capture_intraday=lambda _: True,
    )


def _operation(key, day, kind, amount, currency="rub"):
    return {
        "id": key, "date": _at(day).isoformat(), "type": "OPERATION_TYPE_" + kind,
        "state": "OPERATION_STATE_EXECUTED", "figi": "SYN",
        "payment": {"units": str(amount), "currency": currency},
    }


def _sync(*rows, through=None):
    from financetracker.tracker.operations_sync import sync_operations_for_account
    from financetracker.tracker.runtime import SessionLocal, dt_to_iso_z, logger

    with SessionLocal.begin() as session:
        sync_operations_for_account(
            session, {"id": _ACCOUNT}, operation_pages=lambda *_: iter([list(rows)]),
            dt_to_iso_z=dt_to_iso_z, local_tz=_ZONE, logger=logger, through=through,
        )


def _report(month=6):
    from financetracker.reporting.report_payload import build_monthly_report_payload
    from financetracker.tracker.runtime import SessionLocal

    # The report selects its own isolation level on a new transaction.
    with SessionLocal() as session:
        return build_monthly_report_payload(session, year=2026, month=month, account_id=_ACCOUNT)


def _export():
    from financetracker.bot.dataset import build_dataset_export
    from financetracker.bot.runtime import SessionLocal

    with SessionLocal() as session:
        dataset, *_ = build_dataset_export(session)
        return dataset


class PostgreSQLIncomeMixin:
    def test_invalid_portfolio_preserves_daily_intraday_and_foreign_position(self):
        from financetracker.database.models import IntradayPortfolioSnapshot, PortfolioPosition
        from financetracker.tracker.runtime import SessionLocal

        with SessionLocal.begin() as session:
            _capture(session, "2026-05-31", _portfolio(1000))
            _capture(session, "2026-06-01", _portfolio(1100))
            _capture(session, "2026-06-02", _portfolio(1100, price=11, currency="usd"))
            position_id = session.query(PortfolioPosition).filter_by(currency="USD").one().id

        # Commit even after rejection so rollback cannot hide partial mutation.
        with SessionLocal.begin() as session:
            with self.assertRaises(ValueError):
                _capture(session, "2026-06-02", {})
        with SessionLocal() as session:
            self.assertEqual(session.query(IntradayPortfolioSnapshot).count(), 3)
            self.assertEqual(session.get(PortfolioPosition, position_id).position_value, 110)
        export = _export()
        position, = export["positions_current"]
        self.assertEqual((position["currency"], position["position_value"]), ("USD", 110))
        self.assertEqual(export["summary"]["current_value"], 1100)
        report = _report()
        self.assertEqual(Decimal(report["summary_metrics"]["period_pnl_abs"]), 100)
        self.assertEqual(Decimal(report["timeseries_daily"][-1]["portfolio_value"]), 1100)
        self.assertEqual(report["data_quality"]["excluded_position_currencies"], ["USD"])
        self.assertFalse(report["positions_current"])

    def test_corrected_payment_keeps_delivery_identity_and_counts_once_after_replay(self):
        from financetracker.bot.notification_repository import (
            get_unnotified_income_events, mark_income_event_notified,
        )
        from financetracker.database.models import IncomeEvent, Operation
        from financetracker.tracker.runtime import SessionLocal

        with SessionLocal.begin() as session:
            _capture(session, "2026-05-31", _portfolio(1000))
            _capture(session, "2026-06-16", _portfolio(1100))
        _sync(_operation("income", "2026-06-15", "COUPON", 100))
        with SessionLocal() as session:
            pending, = get_unnotified_income_events(session, _ACCOUNT)
            self.assertTrue(mark_income_event_notified(session, pending["id"]))

        for _ in range(2):
            _sync(_operation("income", "2026-06-16", "COUPON", 100))
            with SessionLocal() as session:
                self.assertEqual(session.query(Operation).count(), 1)
                event = session.query(IncomeEvent).one()
                self.assertEqual((event.id, event.event_date, event.notified), (pending["id"], date(2026, 6, 16), True))
                self.assertEqual(event.net_yield_pct, 10)
                self.assertFalse(get_unnotified_income_events(session, _ACCOUNT))

        exported, = _export()["income_events"]
        self.assertEqual((exported["event_date"], exported["net_amount"]), (date(2026, 6, 16), 100))
        report = _report()
        self.assertEqual(Decimal(report["summary_metrics"]["coupon_net"]), 100)
        self.assertEqual([row["event_date"] for row in report["income_events"]], ["2026-06-16"])

    def test_zero_correction_and_reactivation_never_reopen_delivery(self):
        from financetracker.bot.notification_repository import (
            get_unnotified_income_events, mark_income_event_notified,
        )
        from financetracker.database.models import IncomeEvent
        from financetracker.tracker.runtime import SessionLocal

        payment = _operation("zero", "2026-06-15", "COUPON", 100)
        _sync(payment)
        with SessionLocal() as session:
            self.assertEqual(len(get_unnotified_income_events(session, _ACCOUNT)), 1)
        _sync(_operation("zero", "2026-06-15", "COUPON", 0))
        with SessionLocal() as session:
            self.assertEqual(session.query(IncomeEvent).count(), 0)
            self.assertFalse(get_unnotified_income_events(session, _ACCOUNT))

        coupon = _operation("cancel", "2026-06-16", "COUPON", 80)
        _sync(coupon)
        with SessionLocal() as session:
            pending, = get_unnotified_income_events(session, _ACCOUNT)
            self.assertTrue(mark_income_event_notified(session, pending["id"]))
        _sync(dict(coupon, state="OPERATION_STATE_CANCELED", payment={}))
        with SessionLocal() as session:
            self.assertEqual(session.query(IncomeEvent).count(), 0)
        for _ in range(2):
            _sync(payment, dict(coupon, date=_at("2026-06-17").isoformat()))
            with SessionLocal() as session:
                rows = session.query(IncomeEvent).order_by(IncomeEvent.event_date).all()
                self.assertEqual([row.net_amount for row in rows], [100, 80])
                self.assertTrue(all(row.notification_suppressed and row.notified for row in rows))
                self.assertFalse(get_unnotified_income_events(session, _ACCOUNT))

    def test_historical_reconciliation_is_safe_for_legacy_notification_filter(self):
        from financetracker.bot.notification_repository import get_unnotified_income_events
        from financetracker.database.models import IncomeEvent
        from financetracker.tracker.runtime import SessionLocal

        history = _operation("history", "2026-06-01", "COUPON", 100)
        fresh = _operation("fresh", "2026-06-18", "COUPON", 75)
        for _ in range(2):
            _sync(history, fresh, through=_at("2026-06-18"))
            with SessionLocal() as session:
                historical = session.query(IncomeEvent).filter_by(event_date=date(2026, 6, 1)).one()
                self.assertTrue(historical.notified and historical.notification_suppressed)
                legacy, = session.query(IncomeEvent).filter_by(notified=False).all()
                current, = get_unnotified_income_events(session, _ACCOUNT)
                self.assertEqual((legacy.id, legacy.net_amount), (current["id"], 75))

    def test_tax_and_refund_use_their_own_dates_and_currencies_across_months(self):
        from financetracker.bot.daily_report_repository import get_daily_report_events
        from financetracker.bot.financials_repository import get_income_for_period
        from financetracker.database.models import IncomeEvent
        from financetracker.tracker.runtime import SessionLocal

        with SessionLocal.begin() as session:
            for day, total in (
                ("2026-05-31", 1000), ("2026-06-13", 1100), ("2026-06-14", 1087),
                ("2026-06-15", 1090), ("2026-07-01", 1087),
            ):
                _capture(session, day, _portfolio(total))
        _sync(_operation("rub", "2026-06-13", "COUPON", 100),
              _operation("usd", "2026-06-13", "COUPON", 9, "usd"))
        _sync(
            _operation("tax", "2026-06-14", "BOND_TAX", -13),
            _operation("return", "2026-06-15", "BOND_TAX", 3),
            _operation("usd-tax", "2026-06-14", "BOND_TAX", -2, "usd"),
            _operation("usd-return", "2026-06-15", "BOND_TAX", 1, "usd"),
            _operation("next-tax", "2026-07-01", "BOND_TAX", -5),
            _operation("next-return", "2026-07-01", "BOND_TAX", 2),
        )
        with SessionLocal() as session:
            # Standalone tax legs affect the ledger, without generating a payment notification.
            self.assertEqual(session.query(IncomeEvent).count(), 2)
            self.assertEqual(get_income_for_period(
                session, _ACCOUNT, _at("2026-06-01"), _at("2026-06-30"), currency="RUB",
            ), (90, 0))
            events = get_daily_report_events(session, _ACCOUNT, date(2026, 6, 14), "RUB")
            self.assertEqual([event["amount"] for event in events if event["kind"] == "tax"], [-13])
        export = _export()
        summary = export["summary"]
        self.assertEqual((summary["income_net_total"], summary["taxes_total"], summary["tax_refunds_total"]),
                         (87, 18, 5))
        self.assertEqual([
            (row["income_net"], row["income_taxes"], row["income_tax_refunds"])
            for row in export["timeseries_daily"]
        ], [(0, 0, 0), (100, 0, 0), (-13, 13, 0), (3, 0, 3), (-3, 5, 2)])
        june = _report()
        july = _report(7)
        for payload, expected in ((june, (90, 13, 3)), (july, (-3, 5, 2))):
            metrics = payload["summary_metrics"]
            self.assertEqual(tuple(Decimal(metrics[key]) for key in ("coupon_net", "taxes", "tax_refunds")), expected)
            self.assertEqual(Decimal(metrics["period_pnl_abs"]), expected[0])
        self.assertEqual({
            row["currency"]: tuple(Decimal(row[field]) for field in ("coupons", "taxes", "tax_refunds"))
            for row in june["income_by_currency"]
        }, {"RUB": (90, 13, 3), "USD": (8, 2, 1)})
        self.assertEqual({row["currency"]: Decimal(row["amount"]) for row in june["income_by_asset"]},
                         {"RUB": 90, "USD": 8})

    def test_foreign_income_and_deposit_keep_their_units_in_export_and_html(self):
        from financetracker.reporting.report_html import build_monthly_report_html
        from financetracker.tracker.runtime import SessionLocal

        with SessionLocal.begin() as session:
            _capture(session, "2026-05-31", _portfolio(1000))
            _capture(session, "2026-06-01", _portfolio(1100))
        _sync(_operation("rub", "2026-06-01", "COUPON", 100),
              _operation("usd", "2026-06-01", "COUPON", 9, "usd"),
              _operation("deposit", "2026-06-01", "INPUT", 1234, "usd"))
        export = _export()
        self.assertEqual(export["summary"]["income_net_total"], 100)
        self.assertEqual(export["summary"]["deposits_total"], 0)
        self.assertEqual(export["data_quality"]["unsupported_operation_currencies"], ["USD"])
        report = _report()
        self.assertEqual(Decimal(report["summary_metrics"]["coupon_net"]), 100)
        self.assertEqual(Decimal(report["summary_metrics"]["deposits"]), 0)
        self.assertEqual({row["currency"]: Decimal(row["amount"]) for row in report["income_by_asset"]},
                         {"RUB": 100, "USD": 9})
        html = build_monthly_report_html(report, charts={"skip": None})
        self.assertIn("9.00 USD", html)
        self.assertIn("1234.00 USD", html)
        self.assertNotIn("109.00 ₽", html)
        self.assertNotIn("1 234 ₽", html)

    def test_report_and_export_use_the_same_valuation_when_a_writer_commits(self):
        from datetime import timedelta
        from unittest.mock import patch
        from financetracker.bot.performance_service import compute_portfolio_xirr_and_run_rate
        from financetracker.database.financials import get_net_external_contributions
        from financetracker.database.models import PortfolioSnapshot
        from financetracker.reporting import report_payload
        from financetracker.tracker.runtime import SessionLocal

        with SessionLocal.begin() as session:
            for day, amount in [("2026-05-31", 1000), ("2026-06-01", 1000), ("2026-06-02", 1100)]:
                _capture(session, day, _portfolio(amount))
        end = _at("2026-06-02")
        late = _operation("later", "2026-06-02", "INPUT", 500)
        late["date"] = (end + timedelta(minutes=5)).isoformat()
        _sync(_operation("initial", "2025-06-02", "INPUT", 1000), late)
        with SessionLocal() as reader:
            self.assertEqual(get_net_external_contributions(reader, _ACCOUNT, "RUB", through=end), 1000)
            xirr, *_ = compute_portfolio_xirr_and_run_rate(reader, _ACCOUNT)
            self.assertAlmostEqual(xirr, 0.1, places=5)
        export = _export()["summary"]
        self.assertEqual(export["period_pnl_abs"], 100)
        self.assertAlmostEqual(export["period_twr_pct"], 10, places=5)
        original = report_payload.get_month_snapshots

        def intervening_commit(*args):
            pair = original(*args)
            with SessionLocal.begin() as writer:
                observed = writer.get(PortfolioSnapshot, pair[1]["id"])
                observed.total_value = 1200
                observed.snapshot_at += timedelta(minutes=1)
            return pair

        with patch.object(report_payload, "get_month_snapshots", side_effect=intervening_commit):
            result = _report()
        metrics = result["summary_metrics"]
        self.assertEqual(Decimal(metrics["end_value"]), 1100)
        self.assertEqual(Decimal(result["timeseries_daily"][-1]["portfolio_value"]), 1100)
        self.assertEqual(Decimal(metrics["net_external_flow"]), 500)
        self.assertEqual(Decimal(metrics["valuation_net_external_flow"]), 0)
        self.assertEqual(Decimal(metrics["valuation_pnl_abs"]), 100)
        self.assertIsNone(metrics["period_pnl_abs"])
        self.assertAlmostEqual(float(metrics["period_twr_pct"]), 10, places=5)
        self.assertEqual(Decimal(_report()["summary_metrics"]["end_value"]), 1200)

    def test_calendar_retains_previous_known_coupon_after_payment_date(self):
        from financetracker.bot.payout_repository import get_payout_calendar_events
        from financetracker.domain.payouts import resolve_payout_amount
        from financetracker.tracker.payout_calendar_sync import sync_payout_calendar_for_account
        from financetracker.tracker.runtime import SessionLocal, logger

        with SessionLocal.begin() as session:
            _capture(session, "2026-09-06", _portfolio(1000))
        known = {
            "couponDate": "2026-09-07T10:00:00Z",
            "payOneBond": {"units": "13", "nano": 30_000_000, "currency": "rub"},
        }
        future = {"couponDate": "2026-10-07T10:00:00Z"}
        for today, source in ((date(2026, 9, 6), [known, future]), (date(2026, 9, 8), [future])):
            with SessionLocal.begin() as session:
                stats = sync_payout_calendar_for_account(
                    session, _ACCOUNT, api_get_bond_coupons=lambda *_: source,
                    api_get_dividends=lambda *_: [], local_today=lambda: today,
                    local_tz=_ZONE, horizon_days=90, dividend_record_lookback_days=1, logger=logger,
                )
                self.assertEqual(stats["failed"], 0)
            with SessionLocal() as session:
                rows = get_payout_calendar_events(session, _ACCOUNT, today, date(2026, 11, 30))
                self.assertEqual(len(rows), len(source))
                self.assertEqual(rows[-1]["currency"], "RUB")
                self.assertEqual(resolve_payout_amount(rows[-1], Decimal(13)), (Decimal("113.36"), True))
