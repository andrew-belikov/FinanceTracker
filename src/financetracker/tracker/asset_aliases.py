"""Persistence helpers for stable asset identities across broker payloads."""

from __future__ import annotations

from datetime import timezone

from sqlalchemy import or_

from financetracker.domain.assets import build_asset_alias_lookup

from financetracker.common.time_utils import utc_now
from financetracker.database.models import AssetAlias, Instrument


def upsert_operation_aliases(session, operations) -> None:
    """Load alias and instrument metadata at most once per broker page."""
    rows = [op for op in operations if op.asset_uid]
    if not rows:
        return
    figis = {op.figi for op in rows if op.figi}
    instruments = {
        row.figi: row for row in session.query(Instrument).filter(Instrument.figi.in_(figis))
    } if figis else {}
    aliases = {
        (row.asset_uid, row.instrument_uid, row.figi): row
        for row in session.query(AssetAlias).filter(AssetAlias.asset_uid.in_({op.asset_uid for op in rows}))
    }

    def utc(value):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)

    for op in rows:
        instrument = instruments.get(op.figi)
        ticker = instrument.ticker if instrument is not None else None
        name = op.name or (instrument.name if instrument is not None else None) or op.figi or op.asset_uid
        key = (op.asset_uid, op.instrument_uid, op.figi)
        alias = aliases.get(key)
        if alias is None:
            aliases[key] = AssetAlias(
                asset_uid=op.asset_uid, instrument_uid=op.instrument_uid, figi=op.figi,
                ticker=ticker, name=name, first_seen_at=op.date, last_seen_at=op.date,
            )
            session.add(aliases[key])
            continue

        alias.ticker = ticker or alias.ticker
        alias.name = name
        if utc(op.date) < utc(alias.first_seen_at):
            alias.first_seen_at = op.date
        if utc(op.date) > utc(alias.last_seen_at):
            alias.last_seen_at = op.date
        if session.is_modified(alias):
            alias.updated_at = utc_now()


def resolve_position_aliases(session, positions: list[dict]) -> None:
    """Prefer instrument UID over FIGI and the most recently seen alias within each."""
    missing = [pos for pos in positions if not pos["asset_uid"]]
    if not missing:
        return
    aliases = (
        session.query(AssetAlias.asset_uid, AssetAlias.instrument_uid, AssetAlias.figi)
        .filter(or_(
            AssetAlias.instrument_uid.in_({pos["instrument_uid"] for pos in missing if pos["instrument_uid"]}),
            AssetAlias.figi.in_({pos["figi"] for pos in missing}),
        ))
        .order_by(AssetAlias.last_seen_at.desc(), AssetAlias.id.desc())
    )
    by_uid, by_figi = build_asset_alias_lookup([row._asdict() for row in aliases])
    for pos in missing:
        alias = by_uid.get(pos["instrument_uid"]) or by_figi.get(pos["figi"])
        if alias:
            pos["asset_uid"] = alias["asset_uid"]
