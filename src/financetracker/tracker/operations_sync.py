"""Operation ingestion and income-event reconciliation use cases."""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

from sqlalchemy import func

from financetracker.database.models import Operation
from financetracker.domain.operations import (
    COMMISSION_TYPES, DEPOSIT_TYPES, EXECUTED_OPERATION_STATE, INCOME_OPERATION_TYPE_MAP,
    INCOME_TAX_TYPES, WITHDRAWAL_TYPES,
)
from financetracker.tracker.asset_aliases import upsert_operation_aliases
from financetracker.tracker.income_reconciliation import (
    IncomeChanges, IncomeKey, _reconcile_income_events,
    get_latest_cost_basis as get_latest_cost_basis, income_component,
)
from financetracker.tracker.payloads import (
    json_value as get_json_value, money_to_float, quotation_to_float, required_quotation,
)


PAYMENT_REQUIRED = (
    DEPOSIT_TYPES | WITHDRAWAL_TYPES | INCOME_TAX_TYPES | COMMISSION_TYPES | INCOME_OPERATION_TYPE_MAP.keys()
)
RECONCILIATION_LOOKBACK = timedelta(days=30)
INCREMENTAL_OVERLAP = timedelta(days=1)


def _parse_iso_dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except Exception:
        return None


def guess_deposit_source(description: Optional[str]) -> Optional[str]:
    """
    Очень грубая эвристика источника пополнения по description — на будущее.
    """
    if not description:
        return None
    desc = description.lower()
    if "перевод" in desc and "счет" in desc:
        return "transfer"
    if "перевод" in desc and "счёт" in desc:
        return "transfer"
    if "зарплат" in desc:
        return "salary"
    if "пополнени" in desc:
        return "topup"
    return None


def _upsert_operation(db, acc_id: str, op: dict) -> tuple[Operation, bool]:
    """Compatibility entry point for a single broker operation."""
    _validate_page([op])
    existing = db.query(Operation).filter_by(account_id=acc_id, operation_id=op["id"]).one_or_none()
    operation = _apply_operation(db, acc_id, op, existing)
    upsert_operation_aliases(db, [operation])
    return operation, existing is None


def _apply_operation(db, acc_id, op, existing):
    op_id = op["id"]
    op_type = (
        get_json_value(op, "type")
        or get_json_value(op, "operation_type")
        or (existing.operation_type if existing is not None else None)
        or "OPERATION_TYPE_UNSPECIFIED"
    )
    payment = get_json_value(op, "payment")
    parsed_payment_value = required_quotation(payment) if payment else None
    payment_value = (
        parsed_payment_value
        if parsed_payment_value is not None
        else (float(existing.amount) if existing is not None else 0.0)
    )
    payment_currency_raw = (payment or {}).get("currency")
    payment_currency = (
        str(payment_currency_raw).strip().upper()
        if payment_currency_raw
        else ((existing.currency or "UNKNOWN").upper() if existing is not None else "UNKNOWN")
    )

    op_dt_raw = _parse_iso_dt(get_json_value(op, "date"))
    if op_dt_raw.tzinfo is None:
        op_dt = op_dt_raw.replace(tzinfo=timezone.utc)
    else:
        op_dt = op_dt_raw.astimezone(timezone.utc)

    cancel_dt = _parse_iso_dt(get_json_value(op, "cancel_date_time"))
    if cancel_dt and cancel_dt.tzinfo is None:
        cancel_dt = cancel_dt.replace(tzinfo=timezone.utc)
    elif cancel_dt:
        cancel_dt = cancel_dt.astimezone(timezone.utc)

    values = {
        "account_id": acc_id,
        "operation_id": op_id,
        "operation_type": op_type,
        "cursor": get_json_value(op, "cursor"),
        "broker_account_id": get_json_value(op, "broker_account_id"),
        "parent_operation_id": get_json_value(op, "parent_operation_id"),
        "name": get_json_value(op, "name"),
        "date": op_dt,
        "state": get_json_value(op, "state"),
        "description": get_json_value(op, "description") or get_json_value(op, "asset_uid") or "",
        "instrument_uid": get_json_value(op, "instrument_uid"),
        "figi": get_json_value(op, "figi") or (existing.figi if existing is not None else None),
        "instrument_type": get_json_value(op, "instrument_type"),
        "instrument_kind": get_json_value(op, "instrument_kind"),
        "position_uid": get_json_value(op, "position_uid"),
        "asset_uid": get_json_value(op, "asset_uid"),
        "amount": payment_value,
        "price": quotation_to_float(get_json_value(op, "price")),
        "commission": money_to_float(get_json_value(op, "commission")),
        "yield_amount": money_to_float(get_json_value(op, "yield")),
        "yield_relative": quotation_to_float(get_json_value(op, "yield_relative")),
        "accrued_int": money_to_float(get_json_value(op, "accrued_int")),
        "quantity": get_json_value(op, "quantity"),
        "quantity_rest": get_json_value(op, "quantity_rest"),
        "quantity_done": get_json_value(op, "quantity_done"),
        "currency": payment_currency,
        "cancel_date_time": cancel_dt,
        "cancel_reason": get_json_value(op, "cancel_reason"),
        "source": guess_deposit_source(get_json_value(op, "description")),
    }

    if existing is None:
        operation = Operation(**values)
        db.add(operation)
        return operation

    for field, value in values.items():
        setattr(existing, field, value)
    return existing


def _validate_page(operations: list[dict], logger=None) -> None:
    rejected = Counter()
    for op in operations:
        if not isinstance(op, dict):
            rejected["malformed_row"] += 1
        elif not isinstance(op.get("id"), str) or not op["id"].strip():
            rejected["missing_id"] += 1
        elif _parse_iso_dt(op.get("date")) is None:
            rejected["invalid_timestamp"] += 1
        elif not isinstance(op.get("state"), str) or not op["state"]:
            rejected["missing_state"] += 1
        elif op["state"] == EXECUTED_OPERATION_STATE:
            operation_type = op.get("type") or get_json_value(op, "operation_type")
            if not operation_type:
                rejected["missing_type"] += 1
            elif op.get("payment") or operation_type in PAYMENT_REQUIRED:
                try:
                    required_quotation(op.get("payment"))
                except ValueError:
                    rejected["invalid_payment"] += 1
    if rejected:
        if logger is not None:
            for reason, count in rejected.items():
                logger.error("operations_page_rejected", "Invalid broker operations.",
                             {"error_type": reason, "warnings_count": count})
        raise ValueError("Malformed broker operations: " + ", ".join(sorted(rejected)))


def _sync_operations(
    db,
    account_id: str,
    from_date: Optional[str],
    *,
    operation_pages: Callable,
    local_tz,
    logger,
    affected_income_keys: set[IncomeKey] | None = None,
    notify_from: datetime | None = None,
) -> dict:
    changes = IncomeChanges(affected_income_keys if affected_income_keys is not None else set())
    count_new = count_updated = loaded_total = 0
    for operations in operation_pages(account_id, from_date):
        if not operations:
            continue
        _validate_page(operations, logger)
        loaded_total += len(operations)
        by_id = {
            row.operation_id: row
            for row in db.query(Operation).filter(
                Operation.account_id == account_id,
                Operation.operation_id.in_({op["id"] for op in operations}),
            )
        }
        for op in operations:
            existing = by_id.get(op["id"])
            before = income_component(existing, local_tz)
            previous_state = existing.state if existing is not None else None
            operation = _apply_operation(db, account_id, op, existing)
            if existing is None:
                count_new += 1
                by_id[op["id"]] = operation
            else:
                count_updated += 1
            changes.record(operation, before, previous_state, local_tz)
        upsert_operation_aliases(db, by_id.values())

        logger.info(
            "operations_page_persisted",
            "Persisted operations page in the current transaction.",
            {
                "page_items_count": len(operations),
                "loaded_total": loaded_total,
            },
        )

    stats = {"loaded": loaded_total, "new": count_new, "updated": count_updated}
    if affected_income_keys is None:
        stats.update(_reconcile_income_events(
            db, account_id, changes.affected,
            changes=changes, notify_from=notify_from, local_tz=local_tz,
        ))
    elif changes.affected:
        # Legacy two-step callers keep the same set through reconciliation.
        db.info[("income_changes", account_id)] = db.get_transaction(), changes
    return stats


def sync_operations_for_account(
    db,
    acc_data: dict,
    *,
    operation_pages: Callable,
    dt_to_iso_z: Callable[[datetime], str],
    local_tz,
    logger,
    reconcile: bool = False,
    through: datetime | None = None,
):
    """Тянем операции и сохраняем в operations (идемпотентно по operation_id)."""
    acc_id = str(acc_data.get("id"))
    opened_iso = acc_data.get("openedDate") or acc_data.get("opened_date")

    last_dt: Optional[datetime] = (
        db.query(func.max(Operation.date))
        .filter(Operation.account_id == acc_id)
        .scalar()
    )

    from_iso = opened_iso
    notify_from = through - INCREMENTAL_OVERLAP if through else None
    if last_dt is not None:
        if last_dt.tzinfo is None:
            last_dt = last_dt.replace(tzinfo=timezone.utc)
        normal_start = last_dt - INCREMENTAL_OVERLAP
        start = normal_start
        if reconcile:
            start = min(start, (through or last_dt) - RECONCILIATION_LOOKBACK)
        opened = _parse_iso_dt(opened_iso)
        if opened is not None:
            start = max(start, opened if opened.tzinfo else opened.replace(tzinfo=timezone.utc))
        from_iso = dt_to_iso_z(start)
        notify_from = min(normal_start, notify_from) if notify_from else normal_start

    # После расширения схемы OperationItem может потребоваться дозаполнение
    # новых колонок у исторических строк. Если видим пустые новые поля,
    # делаем backfill с даты открытия счёта.
    needs_backfill = (
        db.query(Operation.id)
        .filter(
            Operation.account_id == acc_id,
            Operation.state.is_(None),
        )
        .first()
        is not None
    )
    if needs_backfill and opened_iso:
        from_iso = opened_iso
        logger.info(
            "operations_backfill_started",
            "Detected incomplete OperationItem fields; starting backfill from account open date.",
            {"account_id": acc_id, "from": from_iso},
        )

    stats = _sync_operations(
        db,
        acc_id,
        from_iso,
        operation_pages=operation_pages,
        local_tz=local_tz,
        logger=logger,
        notify_from=notify_from,
    )

    logger.info(
        "operations_sync_completed",
        "Operations sync completed.",
        {"account_id": acc_id, **stats},
    )
