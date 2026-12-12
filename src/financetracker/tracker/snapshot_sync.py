"""Portfolio snapshot persistence use case."""

from __future__ import annotations

from datetime import datetime, time
from typing import Callable, Optional

from financetracker.database.intraday import purge_delivered_intraday_days_before
from financetracker.database.models import (
    Instrument,
    IntradayPortfolioPosition,
    IntradayPortfolioSnapshot,
    PortfolioPosition,
    PortfolioSnapshot,
)
from financetracker.tracker.asset_aliases import resolve_position_aliases
from financetracker.tracker.snapshot_payload import (
    compute_expected_yield_pct as compute_expected_yield_pct,
    parse_portfolio,
)


def _ensure_instruments(db, figis, fetch: Callable, *, refresh=False) -> dict[str, Instrument]:
    if not figis:
        return {}
    instruments = {
        row.figi: row
        for row in db.query(Instrument).filter(Instrument.figi.in_(figis))
    }
    for figi in figis:
        inst = instruments.get(figi)
        if inst is None:
            inst = instruments[figi] = Instrument(figi=figi)
            db.add(inst)
        if refresh or not (inst.ticker and inst.name):
            data = fetch(figi) or {}
            inst.ticker = data.get("ticker") or inst.ticker
            inst.name = data.get("name") or inst.name
            inst.class_code = data.get("classCode") or inst.class_code
            inst.instrument_type = data.get("instrumentType") or inst.instrument_type
    db.flush()
    return instruments


def ensure_instrument(db, figi: str, instr_data: Optional[dict]) -> Instrument:
    return _ensure_instruments(db, [figi], lambda _: instr_data, refresh=True)[figi]


def is_intraday_capture_window(
    observed_at: datetime,
    *,
    local_tz,
    cutoff_hour: int,
    cutoff_minute: int,
) -> bool:
    """Whether an observation belongs to the weekday intraday digest window."""
    local_observed_at = observed_at.astimezone(local_tz)
    return (
        local_observed_at.weekday() < 5
        and local_observed_at.timetz().replace(tzinfo=None)
        < time(hour=cutoff_hour, minute=cutoff_minute)
    )



def take_snapshot_for_account(
    db,
    acc_data: dict,
    *,
    api_get_portfolio: Callable,
    api_get_instrument_by_figi: Callable,
    utc_now: Callable,
    local_today: Callable,
    portfolio_currency: str,
    logger,
    should_capture_intraday: Callable[[datetime], bool],
):
    """
    Делаем/перезаписываем снапшот за текущий день для одного счёта.
    """
    acc_id = str(acc_data.get("id"))
    acc_name = acc_data.get("name") or "IIS"

    currency = portfolio_currency.strip().upper()
    aggregates, positions = parse_portfolio(api_get_portfolio(acc_id), currency)
    if aggregates["total_value"] == 0 and not positions:
        logger.warning(
            "empty_portfolio_recheck",
            "Rechecking an empty portfolio response before saving a snapshot.",
        )
        aggregates, positions = parse_portfolio(api_get_portfolio(acc_id), currency)

    snapshot_at_utc = utc_now()
    snap_date = local_today()
    resolve_position_aliases(db, positions)
    instruments = _ensure_instruments(
        db, list(dict.fromkeys(pos["figi"] for pos in positions)), api_get_instrument_by_figi
    )

    # Ищем снапшот за этот день по этому счёту
    snap: Optional[PortfolioSnapshot] = (
        db.query(PortfolioSnapshot)
        .filter(
            PortfolioSnapshot.account_id == acc_id,
            PortfolioSnapshot.snapshot_date == snap_date,
        )
        .one_or_none()
    )
    if snap is None:
        snap = PortfolioSnapshot(
            account_id=acc_id,
            account_name=acc_name,
            snapshot_at=snapshot_at_utc,
            snapshot_date=snap_date,
            currency=currency,
        )
        db.add(snap)
        db.flush()
    else:
        # перезаписываем снапшот текущего дня
        snap.account_name = acc_name
        snap.snapshot_at = snapshot_at_utc
        snap.currency = currency
        # удаляем старые позиции
        db.query(PortfolioPosition).filter(
            PortfolioPosition.snapshot_id == snap.id
        ).delete()
        db.flush()

    # The canonical snapshot remains one row per account/day. Intraday rows are
    # a separate append-only observation stream used by the evening summary.
    for field, value in aggregates.items():
        setattr(snap, field, value)

    capture_intraday = should_capture_intraday(snapshot_at_utc)
    intraday_snap = None
    if capture_intraday:
        has_valued_observation = db.query(IntradayPortfolioSnapshot.id).filter(
            IntradayPortfolioSnapshot.account_id == acc_id,
            IntradayPortfolioSnapshot.snapshot_date == snap_date,
            IntradayPortfolioSnapshot.total_value.isnot(None),
        ).first()
        if has_valued_observation is None:
            purge_delivered_intraday_days_before(db, acc_id, snap_date)
        intraday_snap = IntradayPortfolioSnapshot(
            account_id=acc_id,
            account_name=acc_name,
            snapshot_at=snapshot_at_utc,
            snapshot_date=snap_date,
            currency=currency,
            **aggregates,
        )
        db.add(intraday_snap)

    db.flush()

    for position_fields in positions:
        inst = instruments[position_fields["figi"]]
        position_fields.update(instrument_id=inst.id, ticker=inst.ticker, name=inst.name)
        db.add(PortfolioPosition(snapshot_id=snap.id, **position_fields))
        if intraday_snap is not None:
            db.add(
                IntradayPortfolioPosition(
                    snapshot_id=intraday_snap.id,
                    **position_fields,
                )
            )

    db.flush()

    # Структурированное сообщение о сохранении снапшота
    logger.info(
        "snapshot_saved",
        "Portfolio snapshot saved.",
        {
            "account_id": acc_id,
            "account_name": acc_name,
            "positions": len(positions),
            "intraday_snapshot_id": intraday_snap.id if intraday_snap else None,
            "intraday_captured": capture_intraday,
        },
    )
