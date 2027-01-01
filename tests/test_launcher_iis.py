"""Synthetic provider protocol through to the private launcher file."""

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, UTC
from decimal import Decimal
from email.message import Message
from io import BytesIO, StringIO
from ipaddress import IPv4Address
import json
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from jsonschema import Draft202012Validator

from financetracker.domain.operations import EXECUTED_OPERATION_STATE, IIS_TAX_DEDUCTION_CATEGORY
from financetracker.provider import launcher_iis as worker
from financetracker.provider.protocol import request
from financetracker.provider.source import Source
from scripts import export_launcher_iis as host


OPEN = datetime(2026, 12, 30, 21, 15, tzinfo=UTC)  # 31 December in Moscow
DAY = timedelta(days=1)
SCHEMA = Path(__file__).resolve().parents[1] / "docs/contracts/launcher-iis.schema.json"


def source(values):
    db = Source(worker.ZONE, account="private-account")
    for i, value in enumerate([100, 100, *values], -1):
        instant = OPEN + i * DAY
        db.snapshots.append(
            dict(
                id=i + 2,
                snapshot_date=instant.astimezone(worker.ZONE).date(),
                snapshot_at=instant,
                currency="RUB",
                total_value=Decimal(str(value)),
            )
        )
    db.synced = db.snapshots[-1]["snapshot_at"]
    return db


def movement(index, instant, amount, code="INPUT", **extra):
    return (
        dict(
            operation_id=str(index),
            date=instant,
            amount=Decimal(amount),
            operation_type="OPERATION_TYPE_" + code,
            currency="RUB",
            state=EXECUTED_OPERATION_STATE,
        )
        | extra
    )


def history(db, now):
    # Exercise the actual request, projection and wire encoding. Only HTTP and SQL are simulated.
    with patch.object(worker, "HTTPConnection") as client:
        connection = client.return_value

        def respond(method, path, body, headers):
            message = Message()
            for name, value in headers.items():
                message[name] = value
            message["Content-Length"] = str(len(body))
            code, raw, _, _ = request(
                message, path, method, BytesIO(body.encode()), b"demo", b"key", lambda *_: db, now
            )
            response = connection.getresponse.return_value
            response.status = code
            response.read.side_effect = BytesIO(raw).read

        connection.request.side_effect = respond
        result = worker.history(now.astimezone(worker.ZONE).date(), IPv4Address("172.22.1.4"), "demo")
        client.assert_called_once_with("172.22.1.4", 8080, timeout=8)
        return result


class LauncherReturnTests(unittest.TestCase):
    def test_external_cash_and_deduction_at_exact_observation_boundaries(self):
        db = source([150, 165, "128.50"])
        db.operations = [
            movement(0, OPEN, 90),
            movement(1, OPEN + DAY, 50),
            movement(2, OPEN + 2 * DAY, 15, cashflow_category=IIS_TAX_DEDUCTION_CATEGORY),
            movement(3, OPEN + 2 * DAY, 200, state="OPERATION_STATE_CANCELED"),
            movement(4, OPEN + 3 * DAY, -20, "OUTPUT"),
            movement(5, OPEN + 3 * DAY + timedelta(seconds=1), 500),
        ]
        now = db.synced + timedelta(minutes=5)
        result = history(db, now)
        card = worker.project(result, now)
        updated = int(db.synced.timestamp())
        self.assertEqual(
            card,
            dict(
                updated_at=updated,
                next_update_at=updated + 60,
                day_percent=-10,
                month_percent=-1,
                chart_percent=[0, 10, -1],
                balance_rub=128.5,
            ),
        )
        self.assertEqual(card, worker.project(result, now + timedelta(hours=1)))
        schema = json.loads(SCHEMA.read_text())
        Draft202012Validator.check_schema(schema)
        Draft202012Validator(schema).validate(card)

    def test_first_and_last_day(self):
        for days in (1, 31):
            with self.subTest(days=days):
                db = source([101] * days)
                card = worker.project(history(db, db.synced), db.synced)
                self.assertEqual(card["chart_percent"], [1] * days)
                self.assertEqual(card["day_percent"], 1 if days == 1 else 0)

    def test_reject_incomplete_or_incomparable_history(self):
        now = OPEN + 3 * DAY
        for case in ("sync", "gap", "opening", "currency", "foreign_flow", "missing", "zero"):
            with self.subTest(case=case), self.assertRaises(ValueError):
                db = source([100] * 3)
                if case == "sync":
                    db.synced -= timedelta(microseconds=1)
                elif case == "gap":
                    db.snapshots.pop(-2)
                elif case == "opening":
                    del db.snapshots[:2]
                elif case == "currency":
                    db.snapshots[-1]["currency"] = "USD"
                elif case == "foreign_flow":
                    db.operations = [movement(1, now, 10, currency="USD")]
                else:
                    db.snapshots[2]["total_value"] = None if case == "missing" else Decimal(0)
                worker.project(history(db, now), now)

    def test_reject_future_previous_day_and_truncated_response(self):
        db = source([100])
        result = history(db, db.synced)
        for instant in (db.synced - timedelta(seconds=1), db.synced + DAY):
            with self.assertRaises(ValueError):
                worker.project(result, instant)
        result["data"]["next_cursor"] = "more"
        with self.assertRaises(ValueError):
            worker.project(result, db.synced)


class PublicationTests(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.directory = Path(scratch.name)
        self.key = self.directory / "bearer"
        self.key.write_bytes(b"synthetic" * 5)
        self.key.chmod(0o600)
        self.target = self.directory / "iis.json"

    def test_only_fixed_account_on_live_internal_provider(self):
        for error in (
            "auto",
            "empty",
            "alias",
            "stopped",
            "changed",
            "external",
            "public",
            "local",
            "ipv6",
            None,
        ):
            with self.subTest(error=error):
                ip = {"public": "8.8.8.8", "local": "127.0.0.1", "ipv6": "::1"}.get(error, "172.22.1.4")
                endpoint = json.dumps(
                    {
                        "IPAddress": ip,
                        "NetworkID": "selected",
                        "Aliases": ["wrong" if error == "alias" else "ft-provider-listener"],
                    }
                )
                account = {"auto": " Auto ", "empty": ""}.get(error, "chosen")
                running = "false" if error == "stopped" else "true"
                container = f"{running}\n{endpoint}\nTINKOFF_ACCOUNT_ID={account}"
                network = {"changed": "true bridge other", "external": "false bridge selected"}.get(
                    error, "true bridge selected"
                )
                with patch.object(
                    host.subprocess, "check_output", side_effect=[container, network]
                ) as docker:
                    if error:
                        with self.assertRaises(ValueError):
                            host.provider_address()
                    else:
                        self.assertEqual(host.provider_address(), IPv4Address(ip))
                        for call in docker.call_args_list:
                            args = call.args[0]
                            self.assertEqual(
                                args[:3], ["docker", "--host=unix:///var/run/docker.sock", "inspect"]
                            )
                        self.assertIn(host.NETWORK, docker.call_args_list[0].args[0][-2])
                        self.assertEqual(docker.call_args_list[0].args[0][-1], host.PROVIDER)
                        self.assertEqual(docker.call_args_list[1].args[0][-1], host.NETWORK)

    def test_atomic_private_replacement_and_failed_retry(self):
        self.target.write_bytes(b"previous")
        inode = self.target.stat().st_ino
        address = IPv4Address("172.22.1.4")
        with (
            patch.object(host, "provider_address", return_value=address),
            patch.object(host, "export", return_value=b"complete") as export,
        ):
            with (
                patch.object(host.os, "fsync", side_effect=OSError("interrupted")),
                self.assertRaises(OSError),
            ):
                host.publish(self.directory, self.key)
            self.assertEqual(self.target.read_bytes(), b"previous")
            self.assertFalse(list(self.directory.glob(".iis-*")))
            host.publish(self.directory, self.key)
            export.assert_called_with(address, "synthetic" * 5)
            self.assertEqual(stat.S_IMODE(self.target.stat().st_mode), 0o600)
            self.assertNotEqual(self.target.stat().st_ino, inode)
            export.return_value = b"x" * 4097
            with self.assertRaises(ValueError):
                host.publish(self.directory, self.key)
            self.assertEqual(self.target.read_bytes(), b"complete")

    def test_refuse_public_directory_or_unsafe_key(self):
        self.directory.chmod(0o755)
        with self.assertRaises(ValueError):
            host.publish(self.directory, self.key)
        self.directory.chmod(0o700)
        link = self.directory / "link"
        link.symlink_to(self.key)
        with self.assertRaises(OSError):
            host.read_bearer(link)
        self.key.chmod(0o640)
        with self.assertRaises(ValueError):
            host.read_bearer(self.key)
        self.key.chmod(0o600)
        self.key.write_bytes(b"synthetic" * 5 + b"\nheader")
        with self.assertRaises(ValueError):
            host.read_bearer(self.key)

    def test_silent_on_failure(self):
        output = StringIO()
        with (
            redirect_stdout(output),
            redirect_stderr(output),
            patch.object(host, "publish", side_effect=ValueError("private")),
        ):
            self.assertEqual(host.main(), 1)
        self.assertEqual(output.getvalue(), "")
