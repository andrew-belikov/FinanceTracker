"""Reconcile local, executed income components without replaying deliveries."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from itertools import batched
from typing import Callable

from sqlalchemy import Date, String, case, column, select, values

from financetracker.common.time_utils import local_civil_bounds_to_utc, utc_to_local_date
from financetracker.database.models import IncomeEvent, Operation, PortfolioPosition, PortfolioSnapshot
from financetracker.domain.operations import EXECUTED_OPERATION_STATE, INCOME_OPERATION_TYPE_MAP
from financetracker.tracker.income_events import compute_income_net_amount, compute_income_net_yield_pct


IncomeKey = tuple[str, date, str, str]
CANCELED_OPERATION_STATE = "OPERATION_STATE_CANCELED"


def income_component(row: Operation | None, local_tz) -> tuple[IncomeKey | None, bool, bool]:
    """Capture immutable identity before the ORM object changes in place."""
    if row is None or not row.figi or row.operation_type not in INCOME_OPERATION_TYPE_MAP:
        return None, False, False
    event_type, field_name = INCOME_OPERATION_TYPE_MAP[row.operation_type]
    key = (row.figi, utc_to_local_date(row.date, local_tz), event_type, (row.currency or "UNKNOWN").upper())
    return key, field_name == "gross", row.amount > 0


@dataclass
class IncomeChanges:
    affected: set[IncomeKey] = field(default_factory=set)
    # First origin wins if a cursor page repeats a modified operation.
    origins: dict[str, IncomeKey | None] = field(default_factory=dict)
    removed: set[IncomeKey] = field(default_factory=set)
    reactivated: set[str] = field(default_factory=set)

    def record(self, operation, before, previous_state, local_tz):
        old, was_gross, was_positive = before
        new, is_gross, positive = income_component(operation, local_tz)
        # A canceled event no longer has a delivery ID. Its broker operation
        # survives, so a later execution must not open another delivery.
        if is_gross and positive and operation.state == EXECUTED_OPERATION_STATE and (
            previous_state == CANCELED_OPERATION_STATE
            or (previous_state == EXECUTED_OPERATION_STATE and was_gross and not was_positive)
        ):
            self.reactivated.add(operation.operation_id)
        if previous_state != EXECUTED_OPERATION_STATE:
            old = None
        if old:
            self.affected.add(old)
            if was_gross and (new != old or not is_gross or operation.state != EXECUTED_OPERATION_STATE):
                self.removed.add(old)
        if new and operation.state in (EXECUTED_OPERATION_STATE, CANCELED_OPERATION_STATE):
            self.affected.add(new)
        if was_gross or is_gross:
            self.origins.setdefault(operation.operation_id, old if was_gross else None)


@dataclass
class _Income:
    gross: Decimal = Decimal(0)
    tax: Decimal = Decimal(0)
    origins: set[IncomeKey | None] = field(default_factory=set)
    recent: bool = False
    reactivated: bool = False


def _load_components(db, account_id, changes, local_tz, notify_from):
    # Select stored NUMERIC amounts, not unrounded in-memory broker values.
    rows = db.query(
        Operation.operation_type, Operation.operation_id, Operation.figi,
        Operation.amount, Operation.date, Operation.state, Operation.currency,
    ).filter(
        Operation.account_id == account_id,
        Operation.state.in_((EXECUTED_OPERATION_STATE, CANCELED_OPERATION_STATE)),
        Operation.operation_type.in_(tuple(INCOME_OPERATION_TYPE_MAP)),
    )
    events = db.query(IncomeEvent).filter(IncomeEvent.account_id == account_id)
    if changes is not None:
        figis = {key[0] for key in changes.affected}
        days = {key[1] for key in changes.affected}
        first, last = min(days), max(days)
        start, end = local_civil_bounds_to_utc(first, last + timedelta(days=1), local_tz)
        rows = rows.filter(Operation.figi.in_(figis), Operation.date >= start, Operation.date < end)
        events = events.filter(IncomeEvent.figi.in_(figis), IncomeEvent.event_date.between(first, last))
    amounts: dict[IncomeKey, _Income] = defaultdict(_Income)
    for row in rows:
        key, is_gross, _ = income_component(row, local_tz)
        if key is None or (changes is not None and key not in changes.affected):
            continue
        if row.state == CANCELED_OPERATION_STATE:
            if is_gross and changes is not None:
                changes.removed.add(key)
            continue
        amount = Decimal(str(row.amount))
        if is_gross:
            amounts[key].gross += amount
            if changes and row.operation_id in changes.reactivated:
                amounts[key].reactivated = True
            amounts[key].origins.add(changes.origins.get(row.operation_id, key) if changes else key)
            occurred = row.date if row.date.tzinfo else row.date.replace(tzinfo=timezone.utc)
            if notify_from is None or occurred >= notify_from:
                amounts[key].recent = True
        else:
            amounts[key].tax += amount
    # Positive tax corrections are not new gross payments. A lone tax is
    # still available to the period reader through its original operation.
    if changes is not None:
        # A nonpositive gross group deactivates the notification even when
        # the correction kept its key. A lone tax proves no such correction.
        changes.removed.update(
            key for key, item in amounts.items() if item.origins and item.gross <= 0
        )
    incomes = {key: item for key, item in amounts.items() if item.gross > 0}
    existing = {}
    for row in events:
        key = (row.figi, row.event_date, row.event_type, row.currency)
        if changes is None or key in changes.affected:
            existing[key] = row
    return incomes, existing


def find_income_discrepancies(db, account_id: str, *, local_tz) -> list[IncomeKey]:
    """Compare stored events against the complete local ledger without modifying either."""
    with db.no_autoflush:
        incomes, existing = _load_components(db, account_id, None, local_tz, None)
    inconsistent = incomes.keys() ^ existing.keys()
    for key in incomes.keys() & existing.keys():
        item, event = incomes[key], existing[key]
        expected = (item.gross, item.tax, compute_income_net_amount(item.gross, item.tax))
        if (event.gross_amount, event.tax_amount, event.net_amount) != expected:
            inconsistent.add(key)
    return sorted(inconsistent)


def _move_events(incomes, existing):
    """Reuse the delivery key only for a one-to-one relocation to a free key."""
    targets = defaultdict(set)
    for key, item in incomes.items():
        for origin in item.origins:
            targets[origin].add(key)
    moved = set()
    for origin, destinations in targets.items():
        if origin not in existing or origin in incomes or len(destinations) != 1:
            continue
        key, = destinations
        if key in existing or incomes[key].origins != {origin}:
            continue
        event = existing.pop(origin)
        event.figi, event.event_date, event.event_type, event.currency = key
        existing[key] = event
        moved.add(key)
    return moved


def _reconcile_income_events(
    db,
    account_id: str,
    affected_keys: set[IncomeKey],
    *,
    local_tz,
    get_cost_basis: Callable | None = None,
    changes: IncomeChanges | None = None,
    notify_from: datetime | None = None,
) -> dict:
    stats = {"income_created": 0, "income_updated": 0, "income_deactivated": 0}
    if not affected_keys:
        return stats
    if changes is None:
        # Legacy callers pass a plain set between two calls. Never reuse
        # pre-update identities across transactions, accounts or collections.
        pending = db.info.pop(("income_changes", account_id), None)
        if pending and pending[0] is db.get_transaction() and pending[1].affected is affected_keys:
            changes = pending[1]
        else:
            changes = IncomeChanges(affected_keys)
    incomes, existing = _load_components(db, account_id, changes, local_tz, notify_from)
    statuses = {key: (row.notified, row.notification_suppressed) for key, row in existing.items()}
    moved = _move_events(incomes, existing)
    recalculate = {}
    for key, item in incomes.items():
        figi, event_date, event_type, currency = key
        net = compute_income_net_amount(item.gross, item.tax)
        event = existing.get(key)
        new = event is None
        if new:
            event = IncomeEvent(
                account_id=account_id, figi=figi, event_date=event_date,
                event_type=event_type, currency=currency,
                notified=False, notification_suppressed=not item.recent,
            )
            stats["income_created"] += 1
        if key not in moved and item.origins != {key}:
            # A split/merge cannot reuse several delivery IDs. Preserve a
            # confirmed delivery only if it covered every contributing payment.
            states = [statuses.get(origin, (False, False)) for origin in item.origins]
            covered = all(delivered and not held for delivered, held in states)
            ambiguous = event.notified or any(delivered or held for delivered, held in states)
            event.notified = covered
            event.notification_suppressed = not covered and (
                event.notification_suppressed or ambiguous or any(
                    origin != key and origin in statuses for origin in item.origins
                )
            )
        if net <= 0 or item.reactivated:
            event.notification_suppressed = True
        if event.notification_suppressed:
            # Older bots only filter on notified. Keep suppressed rows out of
            # their queue even on rollback, without claiming verified delivery.
            event.notified = True
        expected = (item.gross, item.tax, net)
        if key not in moved and (event.gross_amount, event.tax_amount, event.net_amount) == expected:
            continue
        event.gross_amount, event.tax_amount, event.net_amount = expected
        recalculate[key] = event
        if not new:
            stats["income_updated"] += 1

    with db.no_autoflush:
        bases = _load_cost_bases(db, account_id, recalculate, get_cost_basis)
    for (figi, event_date, _, currency), event in recalculate.items():
        basis = bases.get((figi, event_date, currency))
        event.net_yield_pct = round(compute_income_net_yield_pct(float(event.net_amount), basis), 4)
        if event.id is None:
            db.add(event)

    # Only an observed gross correction or cancellation proves disappearance.
    for key in changes.removed - incomes.keys():
        if key in existing:
            db.delete(existing[key])
            stats["income_deactivated"] += 1
    return stats


def _basis_query(account_id, figi, as_of_date, currency):
    pos, snap = PortfolioPosition, PortfolioSnapshot
    basis = pos.position_value - pos.expected_yield
    if currency is not None:
        basis = case((pos.currency == currency, basis))
    query = (
        select(basis).select_from(pos)
        .join(snap, snap.id == pos.snapshot_id)
        .where(snap.account_id == account_id, pos.figi == figi)
    )
    if as_of_date is not None:
        query = query.where(snap.snapshot_date <= as_of_date)
    return query.order_by(snap.snapshot_date.desc(), snap.snapshot_at.desc(), pos.id.desc()).limit(1)


def _load_cost_bases(db, account_id, changed, callback):
    keys = sorted({(figi, day, cur) for figi, day, _, cur in changed if cur != "UNKNOWN"})
    if callback is not None:
        return {
            key: callback(db, account_id, key[0], as_of_date=key[1], currency=key[2])
            for key in keys
        }
    bases = {}
    for batch in batched(keys, 250):
        requested = values(
            column("figi", String), column("day", Date), column("currency", String)
        ).data(list(batch)).cte("requested")
        cols = requested.c
        basis = _basis_query(account_id, cols.figi, cols.day, cols.currency).correlate(requested)
        for figi, day, cur, value in db.execute(select(requested, basis.scalar_subquery())):
            if value is not None:
                bases[(figi, day, cur)] = float(value)
    return bases


def get_latest_cost_basis(
    db, account_id: str, figi: str, *, as_of_date: date | None = None, currency: str | None = None,
) -> float | None:
    value = db.scalar(_basis_query(account_id, figi, as_of_date, currency))
    return float(value) if value is not None else None
