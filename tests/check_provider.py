"""Exercise the gateway-facing network without ever printing response data."""

from http.client import HTTPConnection
import json
from pathlib import Path
import sys
from time import monotonic
from uuid import uuid4


def call(route, body, status=200, auth=True):
    start = monotonic()
    headers = {"Content-Type": "application/json", "X-Request-ID": str(uuid4())}
    if auth:
        headers["Authorization"] = "Bearer " + (
            Path("/run/secrets/bearer").read_text().strip() if auth is True else auth
        )
    http = HTTPConnection("financetracker-provider", 8080, timeout=8)
    http.request("POST", "/internal/personal-gateway/v1/" + route, json.dumps(body), headers)
    response = http.getresponse()
    assert response.status == status and response.getheader("Cache-Control") == "no-store"
    payload = json.loads(response.read())
    http.close()
    assert monotonic() - start < (2 if not body else 8)
    assert "never-share" not in json.dumps(payload)
    assert payload["source"] == "financetracker" and payload["request_id"] == headers["X-Request-ID"]
    if status == 200:
        return payload["data"]
    assert "data" not in payload


def main():
    call("capabilities", {}, 401, False)
    call("read_data", {}, 401, "synthetic-other")
    catalog = call("capabilities", {})
    assert len(catalog["methods"]) == 5
    for row in catalog["methods"]:
        name = row["name"]
        desc = call("capabilities", dict(method=name))
        assert desc["summary"] == row["summary"]
        data = call("read_data", dict(method=name, params=desc["example_params"]))
        assert data["timezone"]
        if name == "portfolio_snapshot" and len(sys.argv) > 1:
            assert data["value"] == sys.argv[1]
            assert data["items"][0]["ticker"] == "DEMO"
        if len(sys.argv) > 1 and name == "portfolio_calendar":
            assert data["total_count"] == 1 and data["items"][0]["net"] == "8.70"
    for name, p in (
        ("history", {"interval": "intraday"}),
        ("performance", {"view": "by_asset"}),
        ("performance", {"view": "by_month"}),
    ):
        call("read_data", dict(method="portfolio_" + name, params=p))
    print("Provider HTTP checks passed")


if __name__ == "__main__":
    main()
