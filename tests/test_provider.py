"""Synthetic contract, valuation and privacy checks against the public protocol."""

from copy import deepcopy
from datetime import datetime, timedelta, UTC
from decimal import Decimal as D
from email.message import Message
import io
import json
from unittest import TestCase
from uuid import uuid4, UUID
from zoneinfo import ZoneInfo

from jsonschema import Draft7Validator, FormatChecker
import psycopg2

from financetracker.domain.operations import EXECUTED_OPERATION_STATE
from financetracker.provider.protocol import ROOT, request
from financetracker.provider.source import Source

FIRST = datetime(2024, 12, 31, 16, tzinfo=UTC)
LAST = FIRST + timedelta(days=1)
PERIOD = {"from": "2025-01-01", "to": "2025-01-01"}
ISSUE = dict(
    figi="private-figi",
    instrument_uid="private-instrument",
    asset_uid="private-uid",
    ticker="DEMO",
    instrument_type="share",
    name="Демо",
)
MONEY = dict(currency="RUB")


def point(i, value, at):
    return dict(id=i, total_value=D(value), snapshot_at=at, snapshot_date=at.date(), **MONEY)


def position(qty):
    return dict(
        **ISSUE,
        **MONEY,
        quantity=D(qty),
        position_value=D(qty * 100),
        current_price=D(100),
        expected_yield=D(5),
        expected_yield_pct=D("0.5"),
        weight_pct=D(25),
        raw_payload_json="private-raw",
    )


def op(i, code, amount, at=LAST, **fields):
    return dict(
        operation_id="private-" + str(i),
        operation_type="OPERATION_TYPE_" + code,
        amount=D(amount),
        date=at,
        **dict({"currency": "RUB", "state": EXECUTED_OPERATION_STATE}, **fields),
    )


class ProviderTests(TestCase):
    def setUp(self):
        self.db = Source(
            ZoneInfo("Europe/Moscow"),
            account="private-account",
            snapshots=[point(1, 100, FIRST), point(2, 125, LAST)],
            synced=LAST,
            operations=[
                op(1, "INPUT", 20, LAST - timedelta(hours=2)),
                op(2, "INPUT", 30, LAST + timedelta(hours=1)),
            ],
        )
        self.loader = lambda *args: deepcopy(self.db)

    def call(self, body, route="read_data", status=200, auth="Bearer demo", rid=None, verb="POST"):
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        headers = Message()
        headers["Authorization"] = auth
        headers["X-Request-ID"] = rid if rid is not None else str(uuid4())
        headers["Content-Type"] = "application/json"
        headers["Content-Length"] = str(len(raw))
        result, payload, returned, _ = request(
            headers, ROOT + route, verb, io.BytesIO(raw), b"demo", b"key", self.loader, LAST
        )
        data = json.loads(payload)
        self.assertEqual(result, status, data.get("error"))
        UUID(returned)
        self.assertEqual(data["request_id"], returned)
        self.assertNotIn("private-", payload.decode())
        if rid is None:
            self.assertEqual(returned, headers["X-Request-ID"])
        if status != 200:
            self.assertNotIn("data", data)
        return data

    def read(self, method, params=None, status=200):
        name = "portfolio_" + method
        result = self.call(dict(method=name, params=params or {}), status=status)
        if status != 200:
            return result["error"]
        schema = self.call(dict(method=name), "capabilities")["data"]["output_schema"]
        Draft7Validator(schema, format_checker=FormatChecker()).validate(result["data"])
        return result["data"]

    def test_catalog_examples_and_closed_schemas(self):
        self.db.positions[2] = [position(10)]
        methods = self.call({}, "capabilities")["data"]["methods"]
        self.assertEqual(len(methods), 5)
        for row in methods:
            desc = self.call(dict(method=row["name"]), "capabilities")
            self.assertIsNone(desc["as_of"])
            method = desc["data"]
            self.assertEqual(method["summary"], row["summary"])
            for key in ("input_schema", "output_schema"):
                Draft7Validator.check_schema(method[key])
            Draft7Validator(method["input_schema"]).validate(method["example_params"])
            self.read(row["name"][10:], method["example_params"])

    def test_draft7_references_resolve_inside_each_schema(self):
        for row in self.call({}, "capabilities")["data"]["methods"]:
            desc = self.call(dict(method=row["name"]), "capabilities")["data"]
            for key in ("input_schema", "output_schema"):
                schema = desc[key]

                def check(node):
                    if isinstance(node, list):
                        for child in node:
                            check(child)
                    if isinstance(node, dict):
                        if "$ref" in node:
                            self.assertEqual(list(node), ["$ref"])
                            self.assertTrue(node["$ref"].startswith("#/definitions/"))
                            self.assertIn(node["$ref"].split("/")[-1], schema["definitions"])
                        for child in node.values():
                            check(child)

                check(schema)
            validate = Draft7Validator(desc["input_schema"], format_checker=FormatChecker())
            for bad in (
                {"limit": 0},
                {"limit": True},
                {"unknown": 1},
                {"from": "2025-02-31", "to": "2025-03-01"},
            ):
                self.assertFalse(validate.is_valid(bad))
            if row["name"] == "portfolio_performance":
                self.assertLess(len(json.dumps(desc, ensure_ascii=False).encode()), 12500)
                output = Draft7Validator(desc["output_schema"])
                data = self.read("performance")
                self.assertFalse(output.is_valid(dict(data, items=[])))
                self.assertFalse(output.is_valid(dict(data, opening=123)))

    def test_auth_validation_and_no_source_on_discovery(self):
        def fail(*args):
            raise psycopg2.OperationalError("private-payload")

        self.loader = fail
        self.call({}, "capabilities")
        self.call(b"x", status=401, auth="", rid="")
        self.call({}, status=401, auth="Bearer fake")
        self.call({}, status=400, rid="bad")
        self.call({}, status=400, verb="GET")
        self.call({"method": "missing", "params": {}}, status=404)
        self.call({"provider": "private-xx"}, status=400)
        self.call(b'{"method":"x","method":"y"}', status=400)
        self.call(b"x" * 32769, status=413)
        self.read("snapshot", status=503)

    def test_invalid_params(self):
        for p in (
            {"from": "2025-01-01"},
            {"after_at": "2025-01-01T12:00:00Z"},
            dict(PERIOD, after_at="2025-01-01T10:00:00Z", through_at="2025-01-01T11:00:00Z"),
            {"to": "2024-02-31", "from": "2024-01-01"},
            {"from": "2024-02-01", "to": "2024-01-01"},
            {"assets": []},
            {"assets": ["missing"]},
            {"assets": [5]},
            {"limit": True},
            {"limit": 0},
            {"limit": 101},
            {"min_amount": 1},
            {"min_amount": "1e5"},
            {"max_amount": "1", "min_amount": "2"},
            {"cursor": "bad"},
            {"sort": "raw"},
            {"url": "test"},
            {"direction": "all"},
        ):
            self.assertEqual(self.read("operations", p, 400)["code"], "invalid_params")
        self.read("performance", dict(limit=1), 400)
        self.read("calendar", {"from": "2024-12-31", "to": "2025-01-01"}, 400)

    def test_first_day_boundaries_and_corrected_values(self):
        self.db.operations.insert(0, op(0, "INPUT", 999, FIRST))
        for view in ("summary", "by_month"):
            result = self.read("performance", dict(PERIOD, view=view))
            self.assertEqual(result["profit"], "5")
            self.assertEqual(result["twr_pct"], "5.0")
            self.assertEqual(result["deposits"], "20")
            self.assertEqual(result["drawdown_pct"], "0")
        self.assertEqual(self.read("history", PERIOD)["items"][0]["profit"], "5")
        self.assertEqual(self.read("operations", PERIOD)["total_count"], 2)
        params = dict(after_at="2024-12-31T16:00:00Z", through_at="2025-01-01T16:00:00Z")
        self.assertEqual(self.read("operations", params)["total_count"], 1)
        self.db.snapshots[-1]["total_value"] = D(130)
        self.assertEqual(self.read("performance", PERIOD)["profit"], "10")
        self.db.synced = FIRST
        self.assertIsNone(self.read("performance", PERIOD)["profit"])

    def test_coupon_not_added_twice_and_mixed_currency(self):
        self.db.snapshots = [point(1, 100000, FIRST), point(2, 135000, LAST)]
        self.db.operations = [op(1, "INPUT", 30000), op(2, "COUPON", 5000)]
        result = self.read("performance", PERIOD)
        self.assertEqual((result["growth"], result["profit"]), ("35000", "5000"))
        self.assertEqual(result["components"]["other"], "0")
        self.db.operations.append(op(3, "OUTPUT", -3, currency="USD"))
        self.assertIsNone(self.read("performance", PERIOD)["profit"])

    def test_annual_xirr_and_flow_adjusted_drawdown(self):
        end = FIRST + timedelta(days=365)
        self.db.synced = end
        self.db.snapshots.append(point(3, 110, end))
        self.db.operations = []
        r = self.read("performance")
        self.assertAlmostEqual(float(r["xirr_pct"]), 10, places=6)
        self.assertAlmostEqual(float(r["drawdown_pct"]), -12, places=6)
        self.db.operations = [op(1, "OUTPUT", -30)]
        self.db.snapshots[1]["total_value"] = D(70)
        self.assertEqual(float(self.read("performance")["drawdown_pct"]), 0)

    def test_closed_round_trip_commission_tax_and_iis(self):
        self.db.operations = [
            op(1, "BUY", -100, quantity_done=1, price=D(100), **ISSUE),
            op(2, "SELL", 110, quantity=1, price=D(110), commission=D(-1), **ISSUE),
        ]
        params = dict(PERIOD, view="by_asset")
        self.assertEqual(D(self.read("performance", params)["items"][0]["contribution"]), 10)
        self.db.operations.extend(
            [
                op(3, "BROKER_FEE", -1, parent_operation_id="private-2"),
                op(4, "DIVIDEND", 10, **ISSUE),
                op(5, "DIVIDEND_TAX", -2, parent_operation_id="private-4"),
                op(6, "TAX", 1),
                op(7, "INPUT", 7, cashflow_category="iis_tax_deduction"),
                op(8, "BUY", -55, state="OPERATION_STATE_CANCELED", **ISSUE),
            ]
        )
        result = self.read("performance", params)
        self.assertEqual(D(result["items"][0]["contribution"]), 17)
        self.assertEqual(result["components"]["deduction"], "7")
        self.assertEqual(result["components"]["tax_refund"], "1")
        self.assertEqual(result["deposits"], "0")
        self.assertEqual(
            self.read("operations", dict(type="OPERATION_TYPE_DIVIDEND"))["items"][0]["net"], "8"
        )
        self.db.operations[1]["quantity"] = 2
        self.assertIsNone(self.read("performance", params)["items"][0]["contribution"])

    def test_snapshot_missing_dates_empty_period_and_gaps(self):
        self.db.snapshots[-1] = point(2, 135, LAST + timedelta(days=1))
        err = self.read("snapshot", dict(date="2025-01-01"), 404)
        self.assertEqual(err["details"], dict(before="2024-12-31", after="2025-01-02"))
        self.assertEqual(self.read("snapshot", dict(date="2025-01-01", match="on_or_before"))["value"], "100")
        self.assertEqual(self.read("history", PERIOD)["total_count"], 0)
        self.assertIsNone(self.read("performance", PERIOD)["profit"])
        self.assertEqual(self.read("history")["items"][-1]["gap_days"], 1)
        self.db.snapshots = []
        self.read("snapshot", status=404)
        self.assertEqual(self.read("performance", dict(view="by_month"))["items"], [])

    def test_aliases_closed_position_and_ambiguity(self):
        self.db.positions = {1: [position(10)], 3: [dict(position(20), ticker="RENAMED", figi="private-b")]}
        self.db.snapshots.append(point(3, 2000, LAST + timedelta(days=1)))
        for symbol in ("DEMO", "RENAMED"):
            rows = self.read("history", dict(assets=[symbol]))["items"]
            self.assertEqual([r["price"] for r in rows], ["100", None, "100"])
            self.assertEqual([r["value"] for r in rows], ["1000", None, "2000"])
            self.assertFalse(rows[1]["held"])
        self.db.aliases = [dict(ISSUE, asset_uid="private-other", instrument_uid=None, figi="private-other")]
        err = self.read("snapshot", dict(assets=["DEMO"]), 400)
        self.assertEqual(len(err["details"]["candidates"]), 2)
        self.assertEqual(self.read("snapshot", dict(min_value="2001"))["total_count"], 0)

    def test_pages_totals_statuses_and_mutation(self):
        self.db.operations.extend(
            [op(3, "INPUT", 50, state="CANCELED"), op(4, "INPUT", 3, currency="UNKNOWN")]
        )
        p = dict(limit=2)
        page = self.read("operations", p)
        self.assertEqual(page["total_count"], 4)
        self.assertEqual(page["totals"][0]["amount"], "50")
        self.assertIsNone(page["totals"][1]["amount"])
        p.update(cursor=page["next_cursor"])
        second = self.read("operations", p)
        self.assertEqual(page["totals"], second["totals"])
        self.assertIsNone(second["next_cursor"])
        self.assertEqual(len({r["ref"] for r in page["items"] + second["items"]}), 4)
        self.read("operations", dict(p, order="desc"), 400)
        self.read("history", p, 400)
        self.db.operations[0]["amount"] = D(21)
        self.assertEqual(self.read("operations", p, 409)["code"], "selection_changed")
        self.assertEqual(self.read("operations", dict(currency="USD"))["items"], [])

    def test_ambiguity_after_first_page(self):
        self.db.operations = [op(i, "DIVIDEND", 10, **ISSUE) for i in (1, 2)]
        params = dict(limit=1, assets=["DEMO"])
        params["cursor"] = self.read("operations", params)["next_cursor"]
        self.db.aliases = [dict(ISSUE, asset_uid="private-other", instrument_uid=None, figi="private-other")]
        self.assertEqual(self.read("operations", params, 409)["code"], "selection_changed")
        self.read("operations", dict(params, limit=2), 400)

    def test_calendar_window_estimates_and_unknown(self):
        for i, typ, value in (
            (-1, "coupon", 5),
            (0, "coupon", None),
            (2, "dividend", 3),
            (89, "dividend", None),
            (90, "coupon", 1),
        ):
            self.db.calendar.append(
                dict(
                    ISSUE,
                    id=i,
                    event_type=typ,
                    payment_date=LAST.date() + timedelta(days=i),
                    amount_per_unit=None if value is None else D(value),
                    quantity=D(2),
                    expected_amount=None,
                    currency="RUB",
                    fetched_at=LAST,
                )
            )
        result = self.read("calendar")
        self.assertEqual([r["status"] for r in result["items"]], ["estimated", "published", "unknown"])
        self.assertEqual(result["totals"][0]["net"], "13.92")
        self.assertTrue(result["totals"][0]["approximate"])
        self.assertIsNone(result["totals"][-1]["gross"])
        self.assertEqual(result["totals"][-1]["unknown_count"], 1)
        self.assertEqual(self.read("performance", PERIOD)["components"]["coupon"], "0")

    def test_mixed_opening_duplicate_positions_and_intraday(self):
        self.db.snapshots[0]["currency"] = "USD"
        result = self.read("performance", PERIOD)
        self.assertIsNone(result["profit"])
        self.assertEqual(result["opening_currency"], "USD")
        self.db.positions[2] = [dict(position(10), id=i) for i in (3, 4)]
        self.assertEqual(len({r["ref"] for r in self.read("snapshot")["items"]}), 2)
        self.db.baseline = point(1, 100, FIRST)
        self.db.snapshots = self.db.snapshots[1:]
        self.assertEqual(self.read("history", dict(PERIOD, interval="intraday"))["items"][0]["profit"], "5")

    def test_missing_opening_preserves_closed_assets(self):
        self.db.snapshots = self.db.snapshots[1:]
        self.db.operations = [
            op(1, "BUY", -100, quantity=1, price=D(100), **ISSUE),
            op(2, "SELL", 110, quantity=1, price=D(110), **ISSUE),
        ]
        for params in (PERIOD, {}):
            result = self.read("performance", dict(params, view="by_asset"))
            self.assertEqual(result["total_count"], 1)
            self.assertEqual(result["items"][0]["ticker"], "DEMO")
            self.assertIsNone(result["items"][0]["contribution"])
            self.assertIsNone(result["profit"])

    def test_unique_income_group_and_ambiguous_tax(self):
        self.db.operations = [op(1, "DIVIDEND", 100, **ISSUE), op(2, "DIVIDEND_TAX", -13, **ISSUE)]
        params = dict(type="OPERATION_TYPE_DIVIDEND")
        item = self.read("operations", params)["items"][0]
        self.assertEqual(item["net"], "87")
        self.db.operations.append(op(3, "DIVIDEND", 200, **ISSUE))
        self.assertIsNone(self.read("operations", dict(ref=item["ref"]))["items"][0]["net"])

    def test_figi_only_unambiguous_instrument(self):
        older = dict(ISSUE, asset_uid=None)
        self.db.aliases = [older, dict(older, instrument_uid=None)]
        self.db.operations = [op(1, "SELL", 100, figi=ISSUE["figi"])]
        data = self.read("operations", dict(assets=["DEMO"]))
        self.assertEqual(data["total_count"], 1)

    def test_open_result_uses_positions_first(self):
        self.db.positions[2] = [position(10)]
        self.db.snapshots[-1]["expected_yield"] = D(2)
        data = self.read("performance", dict(PERIOD, view="by_month"))
        self.assertEqual(data["open_result"], "5")
        self.assertEqual(data["items"][0]["open_result"], "5")
        self.db.positions[2] = []
        self.assertEqual(self.read("performance", PERIOD)["open_result"], "2")

    def test_same_day_is_not_a_prior_coupon(self):
        for i, day, value in ((1, -1, D(5)), (2, 0, D(8)), (3, 0, None)):
            self.db.calendar.append(
                dict(
                    ISSUE,
                    id=i,
                    event_type="coupon",
                    payment_date=LAST.date() + timedelta(days=day),
                    amount_per_unit=value,
                    quantity=D(2),
                    expected_amount=None,
                    currency="RUB",
                    fetched_at=LAST,
                )
            )
        self.assertEqual(self.read("calendar")["totals"][0]["gross"], "26.00")

    def test_size_and_freshness(self):
        self.db.positions[2] = [dict(position(1), name="x" * 262144)]
        self.read("snapshot", status=413)
        self.db.synced = None
        res = self.call(dict(method="portfolio_operations", params={}))
        self.assertEqual(res["coverage"], "partial")
        self.assertIsNone(res["as_of"])
        self.assertTrue(res["warnings"])
