import unittest
from contextlib import nullcontext
from datetime import date, datetime, time, timezone
from zoneinfo import ZoneInfo
from types import SimpleNamespace
from unittest import mock

from financetracker.bot import charts, handlers, queries, runtime, year_summary_service


class YearMonthlyDeltaContractTests(unittest.TestCase):
    def _chart(self, operations, *, opening=100, final=100, prior=True):
        base = datetime(2025, 12, 31, 20, tzinfo=timezone.utc) if prior else datetime(2026, 1, 1, 9, tzinfo=timezone.utc)
        end = datetime(2026, 2, 20, 17, tzinfo=timezone.utc)
        first = dict(snapshot_at=base, total_value=opening, currency="RUB")
        snapshots = [
            dict(month_start=date(2026, 1, 1), snapshot_at=datetime(2026, 1, 30, 17, tzinfo=timezone.utc), total_value=100),
            dict(month_start=date(2026, 2, 1), snapshot_at=end, total_value=final),
        ]

        def flows(session, account, *, currency, after, through):
            self.assertEqual((currency, after, through), ("RUB", base, end))
            return [
                dict(date=at, operation_type="OPERATION_TYPE_INPUT" if value > 0 else "OPERATION_TYPE_OUTPUT", amount=value)
                for at, value in operations if after < at <= through
            ]

        axes = mock.MagicMock()
        with (
            mock.patch.object(charts, "db_session", return_value=nullcontext(object())),
            mock.patch.object(charts, "resolve_reporting_account_id", return_value="acc"),
            mock.patch.object(charts, "get_monthly_portfolio_values", return_value=snapshots),
            mock.patch.object(charts, "get_last_snapshot_before_date", return_value=first if prior else None),
            mock.patch.object(charts, "get_first_snapshot_in_period", return_value=first) as fallback,
            mock.patch.object(charts, "get_external_cashflows_raw", side_effect=flows),
            mock.patch.object(charts, "plt") as plot,
        ):
            plot.subplots.return_value = mock.MagicMock(), axes
            charts.build_year_monthly_delta_chart("unused.png", 2026, date(2026, 3, 1))
            self.assertEqual(fallback.called, not prior)
        return axes.bar.call_args.args[1]

    def test_withdrawal_only_month(self):
        self.assertEqual(self._chart([(datetime(2026, 2, 2, tzinfo=timezone.utc), -50)], final=50), [0, 0])

    def test_net_flow_includes_late_january_deposit_and_ignores_future_deposit(self):
        flows = [
            (datetime(2026, 1, 31, tzinfo=timezone.utc), 30),
            (datetime(2026, 2, 20, 17, tzinfo=timezone.utc), -10),
            (datetime(2026, 2, 20, 18, tzinfo=timezone.utc), 75),
        ]
        self.assertEqual(self._chart(flows, final=120), [0, 0])

    def test_first_valuation_excludes_contribution_already_in_opening(self):
        self.assertEqual(self._chart([(datetime(2026, 1, 1, 9, tzinfo=timezone.utc), 100)], prior=False), [0, 0])

    def test_local_january_first_deposit_is_previous_utc_date(self):
        self.assertEqual(self._chart([(datetime(2025, 12, 31, 21, 30, tzinfo=timezone.utc), 100)], opening=0), [0, 0])


class YearCommandBoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def test_command_passes_local_dates_to_snapshot_sql_and_utc_instants_to_operations(self):
        class LeapDay(datetime):
            @classmethod
            def now(cls, tz):
                return datetime(2024, 2, 29, 12, tzinfo=tz)

        for zone_name in ("UTC", "Europe/Moscow"):
            for year in (2025, None):
                zone = ZoneInfo(zone_name)
                start = date(year or 2024, 1, 1)
                end = date(2026, 1, 1) if year else date(2024, 3, 1)
                utc = tuple(datetime.combine(d, time.min, tzinfo=zone).astimezone(timezone.utc) for d in (start, end))
                session = mock.MagicMock()
                session.execute.return_value.mappings.return_value.all.return_value = []
                update = SimpleNamespace(message=mock.AsyncMock(), effective_chat=SimpleNamespace(id=1))
                context = SimpleNamespace(args=[str(year)] if year else [], bot=object())
                with (
                    self.subTest(zone=zone_name, year=year),
                    mock.patch.object(year_summary_service, "datetime", LeapDay),
                    mock.patch.object(year_summary_service, "TZ", zone),
                    mock.patch.object(handlers, "TZ", zone),
                    mock.patch.object(charts, "TZ", zone),
                    mock.patch.object(runtime, "TZ", zone),
                    mock.patch.object(queries, "TZ_NAME", zone_name),
                    mock.patch.object(charts, "db_session", return_value=nullcontext(session)),
                    mock.patch.object(charts, "resolve_reporting_account_id", return_value="acc"),
                    mock.patch.object(handlers, "log_update_received"),
                    mock.patch.object(handlers, "require_authorized_private_chat", return_value=True),
                    mock.patch.object(handlers, "safe_send_message"),
                    mock.patch.object(handlers, "_new_private_temp_path", return_value="unused.png"),
                    mock.patch.object(handlers, "build_year_summary", return_value=("summary", "", "label")) as summary,
                ):
                    await handlers.cmd_year(update, context)
                    self.assertEqual(summary.call_args.kwargs["period"][:2], utc)
                    params = [call.args[1] for call in session.execute.call_args_list]
                    dates = [(p["from_date"], p["to_date"]) for p in params if "from_date" in p]
                    operations = [(p["from_dt"], p["to_dt"]) for p in params if "from_dt" in p]
                    self.assertEqual(dates, [(start, end)] * 2)
                    self.assertEqual(operations, [utc] * 2)  # No valuation means no delta query.


if __name__ == "__main__":
    unittest.main()
