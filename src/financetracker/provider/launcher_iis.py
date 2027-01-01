"""One private FamilyLauncher projection from the existing provider HTTP API."""

from contextlib import closing
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from http.client import HTTPConnection
import json
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

from financetracker.domain.performance import compute_period_delta_excluding_external_flow, compute_twr_series
from financetracker.provider.protocol import ROOT
from financetracker.provider.server import secret


ZONE = ZoneInfo("Europe/Moscow")


def history(today):
    # Include the opening value in the same read-only transaction as all daily flows.
    params = {
        "from": (today.replace(day=1) - timedelta(days=1)).isoformat(),
        "to": today.isoformat(),
        "interval": "day",
    }
    rid = str(uuid4())
    with closing(HTTPConnection("ft-provider-listener", 8080, timeout=8)) as http:
        http.request(
            "POST",
            ROOT + "read_data",
            json.dumps({"method": "portfolio_history", "params": params}),
            {
                "Content-Type": "application/json",
                "X-Request-ID": rid,
                "Authorization": "Bearer " + secret("bearer").decode(),
            },
        )
        response = http.getresponse()
        if response.status != 200:
            raise ValueError
        raw = response.read(262145)
    if len(raw) > 262144:
        raise ValueError
    result = json.loads(raw)
    if (
        result["request_id"] != rid
        or result["source"] != "financetracker"
        or result["version"] != "1"
        or result["data"]["filters"] != params
    ):
        raise ValueError
    return result


def project(result, now):
    today = now.astimezone(ZONE).date()
    data = result["data"]
    rows = data["items"]
    if (
        result["coverage"] != "complete"
        or data["timezone"] != str(ZONE)
        or data["next_cursor"] is not None
        or len(rows) != today.day + 1
    ):
        raise ValueError

    points, flows = [], {}
    opening = today.replace(day=1) - timedelta(days=1)
    for index, row in enumerate(rows):
        day = opening + timedelta(days=index)
        at = datetime.fromisoformat(row["at"])
        value = Decimal(row["value"])
        if (
            row["date"] != day.isoformat()
            or at.tzinfo is None
            or at.astimezone(ZONE).date() != day
            or row["currency"] != "RUB"
            or not value.is_finite()
            or value <= 0
        ):
            raise ValueError
        if index:
            if row["start_at"] != rows[index - 1]["at"]:
                raise ValueError
            # The provider excludes the IIS deduction and checks the operations watermark.
            flows[day] = float(Decimal(row["deposits"]) - Decimal(row["withdrawals"]))
        points.append({"snapshot_date": day, "total_value": value})

    updated = int(at.timestamp())
    if result["as_of"] != rows[-1]["at"] or at > now or not 0 <= int(now.timestamp()) - updated < 86400:
        raise ValueError
    _, values, twr = compute_twr_series(points, flows)
    _, daily = compute_period_delta_excluding_external_flow(values[-2], values[-1], flows[today])
    chart = [round(rate * 100, 8) for rate in twr[1:]]
    return dict(
        updated_at=updated,
        next_update_at=updated + 60,
        day_percent=round(daily, 8),
        month_percent=chart[-1],
        chart_percent=chart,
        balance_rub=values[-1],
    )


def main():
    try:
        result = history(datetime.now(ZONE).date())
        payload = project(result, datetime.now(UTC))
        encoded = json.dumps(payload, allow_nan=False, separators=(",", ":")).encode("utf-8")
        # Only the host's private staging file is writable inside the container.
        Path("/export.json").write_bytes(encoded)
        return 0
    except Exception:
        # Never forward credentials, response bodies, balances or exception text.
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
