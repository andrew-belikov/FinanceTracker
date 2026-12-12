"""Exercise the actual HTTP request handler without sockets or external services."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from io import BytesIO
import json
from threading import BoundedSemaphore
from types import SimpleNamespace
import unittest
from unittest import mock
from zoneinfo import ZoneInfo

from financetracker.reporting import report_payload, report_period, report_pipeline, report_server


def post_month(payload: dict) -> tuple[int, dict]:
    body = json.dumps(payload).encode()
    request = (
        b"POST /reports/monthly/pdf HTTP/1.1\r\nHost: reporter\r\nConnection: close\r\n"
        b"Content-Type: application/json\r\nX-Reporter-Service-Key: synthetic\r\n"
        + f"Content-Length: {len(body)}\r\n\r\n".encode() + body
    )
    response = BytesIO()
    connection = mock.Mock()
    connection.makefile.return_value = BytesIO(request)
    connection.sendall.side_effect = response.write
    with ThreadPoolExecutor(max_workers=1) as pool:
        server = SimpleNamespace(
            service_key="synthetic", socket_timeout_seconds=1, request_timeout_seconds=3,
            request_budget=BoundedSemaphore(1), worker_pool=pool,
        )
        report_server.ReporterRequestHandler(connection, ("localhost", 0), server)
    headers, _, content = response.getvalue().partition(b"\r\n\r\n")
    return int(headers.split()[1]), json.loads(content)


class PeriodValidationTests(unittest.TestCase):
    def test_invalid_period_rejected_before_fetch_narrative_and_render(self):
        with (
            mock.patch.object(report_pipeline, "create_monthly_report_payload") as fetch,
            mock.patch.object(report_pipeline, "build_monthly_report_narrative") as narrative,
            mock.patch.object(report_pipeline, "build_monthly_report_artifact") as render,
        ):
            for field, outside in (("month", (0, 13)), ("year", (1899, 2101))):
                for invalid in (True, False, None, "1", 1.5, [], {}, *outside):
                    with self.subTest(field=field, value=invalid):
                        status, result = post_month({field: invalid})
                        self.assertEqual(status, 400)
                        self.assertEqual(result["error"], "invalid_request")
                        self.assertIn(field, result["message"])
                        with self.assertRaises(report_pipeline.ReportRequestError):
                            report_pipeline.build_monthly_pdf_stub_response({field: invalid})
            fetch.assert_not_called()
            narrative.assert_not_called()
            render.assert_not_called()

    def test_direct_builder_validates_before_first_sql_statement(self):
        session = mock.Mock()
        for year, month in [(True, 1), (2026, True), (2101, 1), (2026, 13), (2026, None)]:
            with self.assertRaises(report_pipeline.ReportRequestError):
                report_payload.build_monthly_report_payload(session, year=year, month=month)
        session.execute.assert_not_called()

    def test_transaction_is_consistent_before_reading_any_facts(self):
        session = mock.Mock()
        with (
            mock.patch.object(report_payload, "get_month_snapshots", side_effect=LookupError) as first_read,
            self.assertRaises(LookupError),
        ):
            report_payload.build_monthly_report_payload(session, year=2026, month=4, account_id="acc")
        first_read.assert_called_once()
        session.execute.assert_called_once()
        self.assertEqual(str(session.execute.call_args.args[0]), "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")

    def test_omitted_fields_use_the_reporting_timezone_and_bounds_are_inclusive(self):
        instant = datetime(2025, 12, 31, 22, tzinfo=timezone.utc)
        with mock.patch.object(report_period, "TZ", ZoneInfo("Europe/Moscow")):
            self.assertEqual(report_payload.resolve_monthly_report_period(now=instant), (2026, 1))
            self.assertEqual(report_period.resolve_request_period({"extra": 7}, now=instant), (2026, 1))
        for year, month in ((1900, 1), (2100, 12)):
            self.assertEqual(report_pipeline.resolve_monthly_report_period(year=year, month=month), (year, month))
