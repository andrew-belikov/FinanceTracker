import asyncio
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace
import unittest
from unittest import mock

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker


from financetracker.tracker import app as tracker_app
from financetracker.tracker import payout_calendar_sync
from financetracker.domain.payouts import resolve_payout_amount

from financetracker.bot.payout_service import render_payout_calendar_text
from financetracker.bot.payout_repository import get_payout_calendar_events
from financetracker.bot import jobs as bot_jobs


async def deliver_now(**kwargs):
    await kwargs["send"]()
    return True


class PayoutCalendarSyncTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite:///:memory:", future=True)
        tracker_app.Base.metadata.create_all(self.engine)
        self.Session = sessionmaker(bind=self.engine, expire_on_commit=False)

    def tearDown(self):
        self.engine.dispose()

    def add_portfolio(self, session):
        bond = tracker_app.Instrument(
            figi="BOND1",
            ticker="BOND",
            name="Облигация",
            instrument_type="bond",
        )
        share = tracker_app.Instrument(
            figi="SHARE1",
            ticker="SHARE",
            name="Акция",
            instrument_type="share",
        )
        snapshot = tracker_app.PortfolioSnapshot(
            account_id="account",
            account_name="ИИС",
            snapshot_at=datetime(2026, 7, 28, 8, 0, 0),
            snapshot_date=date(2026, 7, 28),
            currency="RUB",
        )
        session.add_all([bond, share, snapshot])
        session.flush()
        session.add_all(
            [
                tracker_app.PortfolioPosition(
                    snapshot_id=snapshot.id,
                    instrument_id=bond.id,
                    figi=bond.figi,
                    instrument_uid="bond-uid",
                    ticker=bond.ticker,
                    name=bond.name,
                    instrument_type="bond",
                    quantity=Decimal("10"),
                    currency="RUB",
                    position_value=Decimal("1000"),
                    expected_yield=Decimal("100"),
                ),
                tracker_app.PortfolioPosition(
                    snapshot_id=snapshot.id,
                    instrument_id=share.id,
                    figi=share.figi,
                    instrument_uid="share-uid",
                    ticker=share.ticker,
                    name=share.name,
                    instrument_type="share",
                    quantity=Decimal("3"),
                    currency="RUB",
                ),
            ]
        )
        session.commit()

    @staticmethod
    def coupon_events():
        return [
            {
                "couponDate": "2026-08-01T00:00:00Z",
                "couponNumber": "7",
                "couponStartDate": "2026-05-01T00:00:00Z",
                "couponEndDate": "2026-08-01T00:00:00Z",
                "couponPeriod": 92,
                "payOneBond": {
                    "units": "12",
                    "nano": 500_000_000,
                    "currency": "rub",
                },
                "couponType": "COUPON_TYPE_CONSTANT",
            }
        ]

    @staticmethod
    def dividend_events():
        return [
            {
                "paymentDate": "2026-08-02T00:00:00Z",
                "recordDate": "2026-07-20T00:00:00Z",
                "lastBuyDate": "2026-07-17T00:00:00Z",
                "declaredDate": "2026-07-01T00:00:00Z",
                "dividendNet": {
                    "units": "5",
                    "nano": 0,
                    "currency": "rub",
                },
                "dividendType": "Regular Cash",
            }
        ]

    def test_sync_persists_coupon_and_dividend_amounts_for_current_quantity(self):
        with self.Session() as session:
            self.add_portfolio(session)
            with (
                mock.patch.object(tracker_app, "local_today", return_value=date(2026, 7, 28)),
                mock.patch.object(
                    tracker_app,
                    "api_get_bond_coupons",
                    return_value=self.coupon_events(),
                ),
                mock.patch.object(
                    tracker_app,
                    "api_get_dividends",
                    return_value=self.dividend_events(),
                ) as get_dividends,
            ):
                stats = payout_calendar_sync.sync_payout_calendar_for_account(
                    session,
                    "account",
                    api_get_bond_coupons=tracker_app.api_get_bond_coupons,
                    api_get_dividends=tracker_app.api_get_dividends,
                    local_today=lambda: date(2026, 7, 28),
                    local_tz=tracker_app.LOCAL_TZ,
                    horizon_days=tracker_app.PAYOUT_CALENDAR_HORIZON_DAYS,
                    dividend_record_lookback_days=tracker_app.PAYOUT_DIVIDEND_RECORD_LOOKBACK_DAYS,
                    logger=tracker_app.logger,
                )
                session.commit()

            rows = (
                session.query(tracker_app.PayoutCalendarEvent)
                .order_by(tracker_app.PayoutCalendarEvent.payment_date)
                .all()
            )
            query_rows = get_payout_calendar_events(
                session,
                "account",
                date(2026, 7, 28),
                date(2026, 10, 25),
            )

        self.assertEqual(stats, {"positions": 2, "events": 2, "failed": 0})
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0].event_type, "coupon")
        self.assertEqual(rows[0].amount_per_unit, Decimal("12.500000000"))
        self.assertEqual(rows[0].expected_amount, Decimal("125.00"))
        self.assertEqual(rows[0].coupon_start_date, date(2026, 5, 1))
        self.assertEqual(rows[0].coupon_end_date, date(2026, 8, 1))
        self.assertEqual(rows[0].coupon_period_days, 92)
        self.assertEqual(rows[0].currency, "RUB")
        self.assertEqual(query_rows[0]["coupon_period_days"], 92)
        self.assertEqual(query_rows[0]["cost_basis"], Decimal("900"))
        self.assertEqual(rows[1].event_type, "dividend")
        self.assertEqual(rows[1].expected_amount, Decimal("15.00"))
        self.assertEqual(rows[1].last_buy_date, date(2026, 7, 17))
        self.assertEqual([row["event_type"] for row in query_rows], ["coupon", "dividend"])
        self.assertEqual(
            get_dividends.call_args.args[1],
            "2025-07-27T21:00:00Z",
        )

    def test_failed_refresh_preserves_previous_calendar_rows(self):
        with self.Session() as session:
            self.add_portfolio(session)
            with (
                mock.patch.object(tracker_app, "local_today", return_value=date(2026, 7, 28)),
                mock.patch.object(
                    tracker_app,
                    "api_get_bond_coupons",
                    return_value=self.coupon_events(),
                ),
                mock.patch.object(tracker_app, "api_get_dividends", return_value=[]),
            ):
                tracker_app.sync_payout_calendar_for_account(session, "account")
                session.commit()

            with (
                mock.patch.object(tracker_app, "local_today", return_value=date(2026, 7, 28)),
                mock.patch.object(
                    tracker_app,
                    "api_get_bond_coupons",
                    side_effect=RuntimeError("temporary API failure"),
                ),
                mock.patch.object(tracker_app, "api_get_dividends", return_value=[]),
            ):
                stats = tracker_app.sync_payout_calendar_for_account(session, "account")
                session.commit()

            coupons = session.query(tracker_app.PayoutCalendarEvent).filter_by(
                event_type="coupon"
            ).all()

        self.assertEqual(stats["failed"], 1)
        self.assertEqual(len(coupons), 1)
        self.assertEqual(coupons[0].expected_amount, Decimal("125.00"))

    def test_partial_refresh_is_rolled_back_for_failed_instrument(self):
        with self.Session() as session:
            self.add_portfolio(session)
            with (
                mock.patch.object(tracker_app, "local_today", return_value=date(2026, 7, 28)),
                mock.patch.object(tracker_app, "api_get_bond_coupons", return_value=self.coupon_events()),
                mock.patch.object(tracker_app, "api_get_dividends", return_value=[]),
            ):
                tracker_app.sync_payout_calendar_for_account(session, "account")
                session.commit()

            changed_events = self.coupon_events()
            changed_events[0]["payOneBond"]["units"] = "13"
            original_upsert = payout_calendar_sync._upsert_payout_calendar_event

            def upsert_then_fail(*args, **kwargs):
                original_upsert(*args, **kwargs)
                raise RuntimeError("synthetic persistence failure")

            with (
                mock.patch.object(tracker_app, "local_today", return_value=date(2026, 7, 28)),
                mock.patch.object(tracker_app, "api_get_bond_coupons", return_value=changed_events),
                mock.patch.object(tracker_app, "api_get_dividends", return_value=[]),
                mock.patch.object(payout_calendar_sync, "_upsert_payout_calendar_event", side_effect=upsert_then_fail),
            ):
                stats = tracker_app.sync_payout_calendar_for_account(session, "account")
                session.commit()

            coupon = session.query(tracker_app.PayoutCalendarEvent).filter_by(event_type="coupon").one()

        self.assertEqual(stats["failed"], 1)
        self.assertEqual(coupon.expected_amount, Decimal("125.00"))

    def test_query_exposes_previous_known_coupon_for_unknown_future_payment(self):
        with self.Session() as session:
            self.add_portfolio(session)
            session.add_all(
                [
                    tracker_app.PayoutCalendarEvent(
                        account_id="account",
                        figi="BOND1",
                        event_type="coupon",
                        event_uid="coupon-1",
                        payment_date=date(2026, 9, 7),
                        amount_per_unit=Decimal("13.03"),
                        quantity=Decimal("10"),
                        expected_amount=Decimal("130.30"),
                        currency="RUB",
                        fetched_at=datetime(2026, 8, 4, 6, 0, 0),
                    ),
                    tracker_app.PayoutCalendarEvent(
                        account_id="account",
                        figi="BOND1",
                        event_type="coupon",
                        event_uid="coupon-2",
                        payment_date=date(2026, 10, 7),
                        amount_per_unit=None,
                        quantity=Decimal("10"),
                        expected_amount=None,
                        currency="RUB",
                        fetched_at=datetime(2026, 8, 4, 6, 0, 0),
                    ),
                ]
            )
            session.commit()

            rows = get_payout_calendar_events(
                session,
                "account",
                date(2026, 10, 1),
                date(2026, 10, 31),
            )

        self.assertEqual(len(rows), 1)
        self.assertIsNone(rows[0]["expected_amount"])
        self.assertEqual(
            Decimal(str(rows[0]["previous_coupon_amount_per_unit"])),
            Decimal("13.03"),
        )

    def test_coupon_reference_survives_rollover_only_for_same_issue_and_currency(self):
        first = {"couponDate": "2026-09-06T10:00:00Z", "payOneBond": {"units": "2", "currency": "rub"}}
        known = {
            "couponDate": "2026-09-07T10:00:00Z",
            "payOneBond": {"units": "13", "nano": 30_000_000, "currency": "rub"},
        }
        future = {"couponDate": "2026-10-07T10:00:00Z"}
        with self.Session() as session:
            self.add_portfolio(session)

            def refresh(day, events):
                today = date(2026, 9, day)
                stats = payout_calendar_sync.sync_payout_calendar_for_account(
                    session, "account", api_get_bond_coupons=lambda *_: events,
                    api_get_dividends=lambda *_: [], local_today=lambda: today,
                    local_tz=tracker_app.LOCAL_TZ, horizon_days=90,
                    dividend_record_lookback_days=1, logger=tracker_app.logger,
                )
                session.commit()
                self.assertEqual(stats["failed"], 0)
                return get_payout_calendar_events(session, "account", today, date(2026, 11, 30))

            for rows in (refresh(6, [first, known, future]), refresh(8, [future]), refresh(9, [future])):
                self.assertEqual(rows[-1]["currency"], "RUB")
                self.assertEqual(resolve_payout_amount(rows[-1], Decimal("13")), (Decimal("113.36"), True))
            self.assertEqual(len(rows), 1)
            self.assertEqual(session.query(tracker_app.PayoutCalendarEvent).count(), 2)
            for currency in ("usd", "", "UNKNOWN"):
                row, = refresh(10, [dict(future, payOneBond={"units": "0", "currency": currency})])
                self.assertIsNone(row["previous_coupon_amount_per_unit"])
            session.query(tracker_app.PortfolioPosition).filter_by(figi="BOND1").one().instrument_uid = "other"
            row, = refresh(11, [dict(future, payOneBond={"units": "0", "currency": "rub"})])
            self.assertIsNone(row["previous_coupon_amount_per_unit"])

    def test_successful_empty_refresh_removes_cancelled_event(self):
        with self.Session() as session:
            self.add_portfolio(session)
            with (
                mock.patch.object(tracker_app, "local_today", return_value=date(2026, 7, 28)),
                mock.patch.object(
                    tracker_app,
                    "api_get_bond_coupons",
                    return_value=self.coupon_events(),
                ),
                mock.patch.object(tracker_app, "api_get_dividends", return_value=[]),
            ):
                tracker_app.sync_payout_calendar_for_account(session, "account")
                session.commit()

            with (
                mock.patch.object(tracker_app, "local_today", return_value=date(2026, 7, 28)),
                mock.patch.object(tracker_app, "api_get_bond_coupons", return_value=[]),
                mock.patch.object(tracker_app, "api_get_dividends", return_value=[]),
            ):
                tracker_app.sync_payout_calendar_for_account(session, "account")
                session.commit()

            rows_count = session.query(tracker_app.PayoutCalendarEvent).count()

        self.assertEqual(rows_count, 0)

    def test_unknown_coupon_amount_is_kept_and_cancelled_dividend_is_ignored(self):
        unknown_coupon = self.coupon_events()
        unknown_coupon[0]["payOneBond"] = {
            "units": "0",
            "nano": 0,
            "currency": "",
        }
        cancelled_dividend = self.dividend_events()
        cancelled_dividend[0]["dividendType"] = "Cancelled"

        with self.Session() as session:
            self.add_portfolio(session)
            with (
                mock.patch.object(tracker_app, "local_today", return_value=date(2026, 7, 28)),
                mock.patch.object(
                    tracker_app,
                    "api_get_bond_coupons",
                    return_value=unknown_coupon,
                ),
                mock.patch.object(
                    tracker_app,
                    "api_get_dividends",
                    return_value=cancelled_dividend,
                ),
            ):
                tracker_app.sync_payout_calendar_for_account(session, "account")
                session.commit()

            rows = session.query(tracker_app.PayoutCalendarEvent).all()

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].event_type, "coupon")
        self.assertIsNone(rows[0].amount_per_unit)
        self.assertIsNone(rows[0].expected_amount)
        self.assertEqual(rows[0].currency, "UNKNOWN")


class PayoutCalendarRenderingTests(unittest.TestCase):
    def test_renderer_separates_currencies_and_marks_unknown_amounts(self):
        rows = [
            {
                "figi": "BOND1",
                "instrument_name": "ОФЗ",
                "event_type": "coupon",
                "payment_date": date(2026, 8, 1),
                "coupon_start_date": date(2026, 5, 1),
                "coupon_end_date": date(2026, 8, 1),
                "coupon_period_days": 92,
                "expected_amount": Decimal("125.50"),
                "cost_basis": Decimal("10000"),
                "currency": "RUB",
                "fetched_at": datetime(2026, 7, 28, 6, 0, 0),
            },
            {
                "figi": "SHARE1",
                "instrument_name": "USD Share",
                "event_type": "dividend",
                "payment_date": date(2026, 8, 2),
                "expected_amount": Decimal("10.00"),
                "currency": "USD",
                "fetched_at": datetime(2026, 7, 28, 7, 0, 0),
            },
            {
                "figi": "FLOAT1",
                "instrument_name": "Флоатер",
                "event_type": "coupon",
                "payment_date": date(2026, 8, 3),
                "expected_amount": None,
                "currency": "RUB",
                "fetched_at": datetime(2026, 7, 28, 8, 0, 0),
            },
        ]

        text = render_payout_calendar_text(
            rows,
            start_date=date(2026, 7, 28),
            end_date=date(2026, 10, 25),
            heading="Календарь",
        )

        self.assertIn("Ожидаемая сумма после расчётного налога 13 %", text)
        self.assertIn("109.19 ₽", text)
        self.assertIn("≈ 4.33 % годовых", text)
        self.assertIn("8.70 USD", text)
        self.assertIn("Без известной суммы: 1", text)
        self.assertIn("По месяцам:", text)
        self.assertIn("Август 2026: 109.19 ₽ · 8.70 USD · без известной суммы: 1", text)
        self.assertIn("03.08 · купон · Флоатер · сумма уточняется", text)
        self.assertIn("Данные обновлены: 28.07.2026 09:00 МСК", text)
        self.assertIn("Фактическая сумма и налог могут отличаться", text)
        self.assertIn("это не YTM и не прогноз доходности", text)

    def test_renderer_aggregates_known_net_amounts_by_month(self):
        rows = [
            {
                "figi": "BOND1",
                "instrument_name": "Облигация",
                "event_type": "coupon",
                "payment_date": date(2026, 8, 8),
                "expected_amount": Decimal("100.00"),
                "currency": "RUB",
            },
            {
                "figi": "BOND2",
                "instrument_name": "Облигация 2",
                "event_type": "coupon",
                "payment_date": date(2026, 9, 7),
                "expected_amount": Decimal("200.00"),
                "currency": "RUB",
            },
        ]

        text = render_payout_calendar_text(
            rows,
            start_date=date(2026, 8, 4),
            end_date=date(2026, 11, 1),
            heading="Календарь",
        )

        self.assertIn("Август 2026: 87.00 ₽", text)
        self.assertIn("Сентябрь 2026: 174.00 ₽", text)

    def test_renderer_estimates_unknown_coupon_from_previous_payment(self):
        rows = [
            {
                "figi": "FLOAT1",
                "instrument_name": "Флоатер",
                "event_type": "coupon",
                "payment_date": date(2026, 10, 7),
                "expected_amount": None,
                "previous_coupon_amount_per_unit": Decimal("13.03"),
                "quantity": Decimal("10"),
                "currency": "RUB",
            }
        ]

        text = render_payout_calendar_text(
            rows,
            start_date=date(2026, 8, 4),
            end_date=date(2026, 11, 1),
            heading="Календарь",
        )

        self.assertIn(
            "Ожидаемая сумма после расчётного налога 13 %: ~ 113.36 ₽",
            text,
        )
        self.assertIn("Октябрь 2026: ~ 113.36 ₽", text)
        self.assertIn(
            "07.10 · купон · Флоатер · ~ 113.36 ₽ · по предыдущему купону",
            text,
        )
        self.assertNotIn("Без известной суммы", text)
        self.assertIn("Суммы с `~` оценены по предыдущему купону", text)

    def test_renderer_explains_empty_declared_calendar(self):
        text = render_payout_calendar_text(
            [],
            start_date=date(2026, 7, 28),
            end_date=date(2026, 10, 25),
            heading="Календарь",
        )

        self.assertIn("Ожидаемых купонов и объявленных дивидендов нет", text)
        self.assertIn("после официального объявления", text)


class WeeklyPayoutDeliveryTests(unittest.TestCase):
    def test_weekly_job_builds_monday_to_sunday_window_and_sends_to_all_chats(self):
        @contextmanager
        def fake_db_session():
            yield object()

        context = SimpleNamespace(bot=object())
        now_local = datetime(
            2026,
            8,
            3,
            10,
            0,
            0,
            tzinfo=bot_jobs.PAYOUT_WEEKLY_TZ,
        )
        with (
            mock.patch.object(
                bot_jobs,
                "_claim_scheduled_job_run",
                return_value=(True, True, "attempt"),
            ),
            mock.patch.object(bot_jobs, "db_session", fake_db_session),
            mock.patch.object(
                bot_jobs,
                "resolve_reporting_account_id",
                return_value="account",
            ),
            mock.patch.object(
                bot_jobs,
                "build_payout_calendar_text_for_account",
                return_value="weekly digest",
            ) as build_text,
            mock.patch.object(
                bot_jobs,
                "safe_send_message",
                new=mock.AsyncMock(),
            ) as send_message,
            mock.patch.object(
                bot_jobs,
                "_send_tracked_notification",
                new=mock.AsyncMock(side_effect=deliver_now),
            ),
            mock.patch.object(bot_jobs, "_finalize_scheduled_job_run") as finalize,
            mock.patch.object(bot_jobs, "_heartbeat_scheduled_job_run", return_value=True),
            mock.patch.object(bot_jobs, "TARGET_CHAT_IDS", {1, 2}),
        ):
            asyncio.run(
                bot_jobs._run_payout_weekly_job(
                    context,
                    trigger_source="scheduled",
                    now_local=now_local,
                )
            )

        self.assertEqual(build_text.call_args.kwargs["start_date"], date(2026, 8, 3))
        self.assertEqual(build_text.call_args.kwargs["end_date"], date(2026, 8, 9))
        self.assertEqual(send_message.await_count, 2)
        self.assertEqual(finalize.call_args.kwargs["sent_total"], 2)
        self.assertEqual(finalize.call_args.kwargs["failed_total"], 0)


if __name__ == "__main__":
    unittest.main()
