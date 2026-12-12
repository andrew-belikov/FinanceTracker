"""Broker corrections, late publication and rollback on isolated synthetic data."""

from datetime import date, datetime, timezone
from decimal import Decimal
import unittest
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

from sqlalchemy import event

from financetracker.database.base import Base
from financetracker.database.models import AssetAlias, IncomeEvent, Operation
from financetracker.database.session import create_session_factory
from financetracker.tracker import operations_sync, runtime, tinvest_client
from financetracker.tracker.income_reconciliation import find_income_discrepancies


ZONE = ZoneInfo("Europe/Moscow")
THROUGH = datetime(2026, 7, 3, 10, 0, 0, 654321, tzinfo=timezone.utc)


def operation(key, day="2026-06-30", amount="100", kind="COUPON", currency="rub", figi="A"):
    return {
        "id": key, "figi": figi, "state": "OPERATION_STATE_EXECUTED", "type": "OPERATION_TYPE_" + kind,
        "payment": {"units": amount, "currency": currency}, "date": day + "T12:00:00Z",
    }


class TrackerReconciliationTests(unittest.TestCase):
    def setUp(self):
        engine, self.factory = create_session_factory("sqlite:///:memory:")
        self.addCleanup(engine.dispose)
        Base.metadata.create_all(engine)
        self.db = self.factory()
        self.addCleanup(self.db.close)
        self.engine = engine
        self.addCleanup(setattr, tinvest_client, "post_api", tinvest_client.post_api)

    def sync(self, *rows, **kwargs):
        pages = Mock(return_value=iter([list(rows)]))
        operations_sync.sync_operations_for_account(
            self.db, {"id": "test"}, operation_pages=pages,
            dt_to_iso_z=runtime.dt_to_iso_z, local_tz=ZONE, logger=Mock(), **kwargs,
        )
        self.db.commit()
        return pages.call_args.args[1]

    def test_move_across_local_month_figi_currency_and_type_preserves_delivery_key(self):
        row = operation("coupon")
        self.sync(row)
        original = self.db.query(IncomeEvent).one()
        original.notified = True
        event_id = original.id
        changed = dict(row, date="2026-06-30T21:00:00Z")
        self.sync(changed)
        self.assertEqual(self.db.query(IncomeEvent).one().event_date, date(2026, 7, 1))
        changed = operation("coupon", "2026-07-01", "20", "DIVIDEND", "usd", "B")
        for _ in range(2):
            self.sync(changed)
            event_row = self.db.query(IncomeEvent).one()
            self.assertEqual(self.db.query(Operation).count(), 1)
            self.assertEqual(event_row.id, event_id)
            self.assertTrue(event_row.notified)
            self.assertEqual((event_row.figi, event_row.event_type, event_row.currency), ("B", "dividend", "USD"))
            self.assertEqual(event_row.net_amount, 20)
        self.sync(dict(changed, state="OPERATION_STATE_CANCELED", payment={}))
        self.assertEqual(self.db.query(IncomeEvent).count(), 0)

    def test_split_group_and_merge_into_unnotified_payment_do_not_duplicate_delivery(self):
        self.sync(operation("a"), operation("b", amount="20"))
        original = self.db.query(IncomeEvent).one()
        original.notified = True
        self.sync(operation("b", "2026-07-01", "20"))
        rows = self.db.query(IncomeEvent).order_by(IncomeEvent.event_date).all()
        self.assertEqual([(r.net_amount, r.notified) for r in rows], [(100, True), (20, True)])
        self.sync(operation("c", "2026-07-02", "30"))
        for _ in range(2):
            self.sync(operation("b", "2026-07-02", "20"))
            first, second = self.db.query(IncomeEvent).order_by(IncomeEvent.event_date).all()
            self.assertEqual((first.net_amount, first.notified), (100, True))
            self.assertEqual((second.net_amount, second.notified, second.notification_suppressed), (50, True, True))

    def test_historical_event_with_missing_local_operation_cannot_be_resent(self):
        self.db.add(IncomeEvent(
            account_id="test", figi="A", event_date=date(2026, 6, 30), currency="RUB",
            event_type="coupon", gross_amount=100, tax_amount=0, net_amount=100,
            net_yield_pct=0, notified=True,
        ))
        self.db.commit()
        self.sync(operation("recover"))
        self.sync(operation("recover"))
        recovered = self.db.query(IncomeEvent).one()
        self.assertTrue(recovered.notified or recovered.notification_suppressed)

    def test_late_tax_and_return_follow_gross_only_with_matching_key(self):
        self.sync(operation("coupon"))
        original = self.db.query(IncomeEvent).one()
        original.notified = True
        self.sync(
            operation("tax", "2026-07-01", "-13", "BOND_TAX"),
            operation("return", "2026-07-02", "13", "BOND_TAX"),
            operation("other", "2026-06-30", "-5", "BOND_TAX", "usd"),
        )
        self.assertEqual(self.db.query(IncomeEvent).one().net_amount, 100)
        tax = operation("tax", amount="-13", kind="BOND_TAX")
        self.sync(tax)
        self.assertEqual((original.net_amount, original.tax_amount, original.notified), (87, -13, True))
        self.sync(dict(tax, state="OPERATION_STATE_CANCELED"))
        self.assertEqual((original.net_amount, original.tax_amount), (100, 0))
        self.assertEqual(self.db.query(Operation).count(), 4)

    def test_deep_window_corrects_old_rows_without_replaying_history(self):
        self.sync(operation("last", "2026-07-03", kind="INPUT"))
        old, fresh = operation("old", "2026-06-15"), operation("fresh", "2026-07-03")
        self.assertEqual(self.sync(through=THROUGH), "2026-07-02T12:00:00Z")
        self.assertEqual(
            self.sync(old, fresh, reconcile=True, through=THROUGH), "2026-06-03T10:00:00Z"
        )
        self.sync(old, fresh, through=THROUGH)
        before, now = self.db.query(IncomeEvent).order_by(IncomeEvent.event_date).all()
        self.assertTrue(before.notification_suppressed)
        self.assertTrue(before.notified)
        self.assertFalse(now.notification_suppressed or now.notified)
        self.sync(dict(old, state="OPERATION_STATE_CANCELED"), reconcile=True, through=THROUGH)
        self.assertEqual(self.db.query(IncomeEvent).one().id, now.id)

    def test_read_only_audit_detects_orphan_and_differences_without_repair(self):
        self.sync(operation("coupon"))
        existing = self.db.query(IncomeEvent).one()
        existing.net_amount = Decimal("1")
        self.db.add(IncomeEvent(
            account_id="test", figi="B", event_date=date(2026, 5, 1), currency="RUB",
            event_type="coupon", gross_amount=20, tax_amount=0, net_amount=20, net_yield_pct=0,
        ))
        self.db.commit()
        self.sync()
        before = self.db.query(IncomeEvent).count()
        self.assertEqual(len(find_income_discrepancies(self.db, "test", local_tz=ZONE)), 2)
        self.assertEqual(before, 2)
        self.assertEqual(existing.net_amount, 1)
        self.assertFalse(self.db.deleted or self.db.dirty or self.db.new)

    def test_invalid_second_page_does_not_mark_window_complete(self):
        for bad in ({}, {"items": None}, {"items": [{}]}, {"items": [None]},
                    {"items": [dict(operation("bad"), payment={"units": "bad"})]}):
            with (
                self.subTest(page=bad),
                patch.object(runtime, "utc_now", return_value=THROUGH),
                patch.object(runtime, "due_for_reconciliation", return_value=True),
                patch.object(runtime, "mark_operations_synced") as mark,
                patch.object(runtime, "post_api", side_effect=[
                    {"items": [operation("a")], "hasNext": True, "nextCursor": "after"}, bad,
                ]),
            ):
                with self.assertRaises((ValueError, tinvest_client.OperationsPaginationError)):
                    runtime.sync_operations_for_account(self.db, {"id": "test"})
                self.db.rollback()
                self.assertEqual(self.db.query(Operation).count(), 0)
                mark.assert_not_called()

    def test_empty_page_is_accepted_and_uses_exact_upper_boundary(self):
        with (
            patch.object(runtime, "utc_now", return_value=THROUGH),
            patch.object(runtime, "due_for_reconciliation", return_value=False),
            patch.object(runtime, "mark_operations_synced") as mark,
            patch.object(runtime, "post_api", return_value={"items": [], "hasNext": False}) as post,
        ):
            runtime.sync_operations_for_account(self.db, {"id": "test"})
        self.assertEqual(post.call_args.args[1]["to"], "2026-07-03T10:00:00.654321Z")
        mark.assert_called_once_with(self.db, "test", THROUGH, reconciled=False)

    def test_batched_upsert_aliases_and_basis_are_not_queried_per_record(self):
        counts = []
        event.listen(self.engine, "before_cursor_execute",
                     lambda *args: counts.append(args[2].startswith(("SELECT", "WITH"))))
        for count in (10, 100):
            page = [dict(operation(str(i), figi=str(i)), assetUid=str(i)) for i in range(count)]
            for _ in range(2):
                counts.clear()
                self.sync(*page)
                self.assertLessEqual(sum(counts), 8)
                self.assertEqual(self.db.query(AssetAlias).count(), count)
                self.assertEqual(self.db.query(IncomeEvent).count(), count)
