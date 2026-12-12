import asyncio
import csv
import io
import os
import stat
import tempfile
import threading
import unittest
import weakref
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
import json
import zipfile


PROJECT_ROOT = Path(__file__).resolve().parents[1]



from financetracker.bot import handlers  # noqa: E402
from financetracker.bot import runtime  # noqa: E402
from financetracker.bot import dataset  # noqa: E402
from financetracker.reporting import debug_artifacts  # noqa: E402


class CsvSafetyTests(unittest.TestCase):
    def test_csv_neutralizes_formula_cells_but_preserves_plain_values(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "export.csv"
            runtime.write_csv_file(
                str(path),
                ["value"],
                [
                    {"value": value}
                    for value in ("=1+1", "  +SUM(A1:A2)", "\t@cmd", "-1", "safe")
                ],
            )
            values = [row["value"] for row in csv.DictReader(io.StringIO(path.read_text()))]
        self.assertEqual(values, ["'=1+1", "'  +SUM(A1:A2)", "'\t@cmd", "'-1", "safe"])

    def test_csv_skips_all_unicode_control_and_format_prefixes(self):
        prefixes = ("\x7f", "\x80", "\u200b", "\ufeff")
        values = [f"{prefix}=synthetic" for prefix in prefixes]
        self.assertEqual(
            [runtime.neutralize_csv_cell(value) for value in values],
            [f"'{value}" for value in values],
        )

    def test_dataset_archive_neutralizes_csv_only_and_keeps_json_canonical(self):
        operation_fields = [
            "operation_id", "date_utc", "local_date", "operation_type", "operation_group",
            "cashflow_category", "state", "logical_asset_id", "asset_uid", "instrument_uid",
            "figi", "name", "amount", "currency", "price", "quantity", "commission",
            "yield_amount", "description", "description_has_mojibake", "source",
        ]
        operation = {key: "" for key in operation_fields}
        operation["name"] = "\u200b=synthetic-formula"
        exported = {
            "meta": {"period_end": "2026-08-14"},
            "operations": [dict(operation)],
        }
        with patch.object(
            dataset,
            "build_dataset_export",
            return_value=(exported, [], [], [operation], []),
        ), patch.object(dataset, "db_session"), patch.object(dataset, "build_dataset_readme", return_value="synthetic"):
            archive_path, _ = dataset.create_dataset_archive()
        try:
            with zipfile.ZipFile(archive_path) as archive:
                raw_json = json.loads(archive.read("dataset.json"))
                csv_rows = list(
                    csv.DictReader(io.StringIO(archive.read("operations.csv").decode("utf-8")))
                )
            self.assertEqual(raw_json["operations"][0]["name"], "\u200b=synthetic-formula")
            self.assertEqual(csv_rows[0]["name"], "'\u200b=synthetic-formula")
        finally:
            Path(archive_path).unlink(missing_ok=True)

    def test_dataset_archive_removes_partial_zip_when_write_fails(self):
        exported = {"meta": {"period_end": "2026-08-14"}}
        created_paths = []
        real_named_temporary_file = tempfile.NamedTemporaryFile

        with tempfile.TemporaryDirectory() as directory:
            def create_archive_temp(*args, **kwargs):
                handle = real_named_temporary_file(*args, dir=directory, **kwargs)
                created_paths.append(Path(handle.name))
                return handle

            with patch.object(
                dataset,
                "build_dataset_export",
                return_value=(exported, [], [], [], []),
            ), patch.object(dataset, "db_session"), patch.object(dataset, "build_dataset_readme", return_value="synthetic"), patch.object(
                dataset.tempfile,
                "NamedTemporaryFile",
                side_effect=create_archive_temp,
            ), patch.object(dataset.zipfile.ZipFile, "write", side_effect=OSError("synthetic")):
                with self.assertRaises(OSError):
                    dataset.create_dataset_archive()

            self.assertEqual(len(created_paths), 1)
            self.assertFalse(created_paths[0].exists())
            self.assertEqual(list(Path(directory).glob("fintracker_dataset_*.zip")), [])


class HandlerBudgetTests(unittest.IsolatedAsyncioTestCase):
    async def test_timeout_keeps_command_budget_until_worker_finishes(self):
        worker_started = threading.Event()
        release_worker = threading.Event()
        next_started = threading.Event()

        def slow():
            worker_started.set()
            release_worker.wait(timeout=1)

        def next_command():
            next_started.set()
            return "next"

        with ThreadPoolExecutor(max_workers=1) as executor, patch.object(
            handlers, "BOT_COMMAND_TIMEOUT_SECONDS", 0.01
        ), patch.object(handlers, "BOT_COMMAND_MAX_CONCURRENCY", 1), patch.object(
            handlers, "_BOT_COMMAND_EXECUTOR", executor
        ), patch.object(handlers, "_BOT_COMMAND_SEMAPHORES", weakref.WeakKeyDictionary()):
            with self.assertRaises(asyncio.TimeoutError):
                await handlers.run_blocking_command(slow)
            self.assertTrue(worker_started.is_set())
            next_task = asyncio.create_task(handlers.run_blocking_command(next_command))
            await asyncio.sleep(0.02)
            self.assertFalse(next_started.is_set())
            release_worker.set()
            self.assertEqual(await next_task, "next")

        self.assertTrue(next_started.is_set())

    async def test_timeout_does_not_block_event_loop(self):
        def slow():
            import time
            time.sleep(0.2)
            return "slow"

        heartbeat = asyncio.create_task(asyncio.sleep(0.01, result="alive"))
        with patch.object(handlers, "BOT_COMMAND_TIMEOUT_SECONDS", 0.02), patch.object(
            handlers, "BOT_COMMAND_MAX_CONCURRENCY", 1
        ), patch.object(handlers, "_BOT_COMMAND_SEMAPHORES", weakref.WeakKeyDictionary()):
            with self.assertRaises(asyncio.TimeoutError):
                await handlers.run_blocking_command(slow)
            await asyncio.sleep(0.21)
            result = await handlers.run_blocking_command(lambda: "next")
        self.assertEqual(await heartbeat, "alive")
        self.assertEqual(result, "next")

    async def test_timeout_cleans_artifact_created_after_handler_returns(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "late.zip"

            def build_late_artifact():
                import time
                time.sleep(0.05)
                path.write_bytes(b"private")
                return str(path), "late.zip"

            with self.assertRaises(asyncio.TimeoutError):
                await handlers.run_blocking_command(
                    build_late_artifact,
                    timeout=0.01,
                    timeout_cleanup=handlers._cleanup_returned_path,
                )
            await asyncio.sleep(0.1)
            self.assertFalse(path.exists())

    async def test_history_uses_unique_0600_paths_and_cleans_success_and_error(self):
        paths = []
        modes = []

        def build(path):
            paths.append(path)
            modes.append(stat.S_IMODE(Path(path).stat().st_mode))
            Path(path).write_bytes(b"png")
            return path

        def fail(path):
            paths.append(path)
            modes.append(stat.S_IMODE(Path(path).stat().st_mode))
            Path(path).write_bytes(b"private")
            raise ValueError("synthetic failure")

        def update():
            message = SimpleNamespace(reply_photo=AsyncMock(), reply_text=AsyncMock())
            return SimpleNamespace(
                message=message,
                effective_message=message,
                effective_chat=SimpleNamespace(id=101),
            )

        with patch.object(handlers, "is_authorized", return_value=True), patch.object(
            handlers, "log_update_received"
        ), patch.object(handlers, "build_history_chart", side_effect=build):
            await asyncio.gather(
                handlers.cmd_history(update(), SimpleNamespace(bot=object())),
                handlers.cmd_history(update(), SimpleNamespace(bot=object())),
            )
        self.assertEqual(len(set(paths)), 2)
        self.assertTrue(all(mode == 0o600 for mode in modes))
        self.assertTrue(all(not Path(path).exists() for path in paths))

        with patch.object(handlers, "is_authorized", return_value=True), patch.object(
            handlers, "log_update_received"
        ), patch.object(handlers, "build_history_chart", side_effect=fail):
            await handlers.cmd_history(update(), SimpleNamespace(bot=object()))
        self.assertFalse(Path(paths[-1]).exists())

    async def test_twr_uses_unique_0600_paths_and_cleans_success_and_error(self):
        paths = []
        modes = []

        def build(path):
            paths.append(path)
            modes.append(stat.S_IMODE(Path(path).stat().st_mode))
            Path(path).write_bytes(b"png")
            return "ok", "synthetic summary"

        def fail(path):
            paths.append(path)
            modes.append(stat.S_IMODE(Path(path).stat().st_mode))
            Path(path).write_bytes(b"private")
            raise ValueError("synthetic failure")

        def update():
            message = SimpleNamespace(reply_photo=AsyncMock(), reply_text=AsyncMock())
            return SimpleNamespace(
                message=message,
                effective_message=message,
                effective_chat=SimpleNamespace(id=101),
            )

        with patch.object(handlers, "is_authorized", return_value=True), patch.object(
            handlers, "log_update_received"
        ), patch.object(handlers, "safe_send_message", new=AsyncMock()), patch.object(
            handlers, "_build_twr_artifact", side_effect=build
        ):
            await asyncio.gather(
                handlers.cmd_twr(update(), SimpleNamespace(bot=object())),
                handlers.cmd_twr(update(), SimpleNamespace(bot=object())),
            )
        self.assertEqual(len(set(paths)), 2)
        self.assertTrue(all(mode == 0o600 for mode in modes))
        self.assertTrue(all(not Path(path).exists() for path in paths))

        with patch.object(handlers, "is_authorized", return_value=True), patch.object(
            handlers, "log_update_received"
        ), patch.object(handlers, "_build_twr_artifact", side_effect=fail):
            with self.assertRaises(ValueError):
                await handlers.cmd_twr(update(), SimpleNamespace(bot=object()))
        self.assertFalse(Path(paths[-1]).exists())


class DebugArtifactTests(unittest.TestCase):
    def test_debug_artifacts_require_explicit_protected_dir_and_are_bounded(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("REPORT_DEBUG_DIR", None)
            with self.assertRaises(ValueError):
                debug_artifacts.save_debug_text(kind="payload", suffix=".json", text="private")
        with patch.dict(os.environ, {"REPORT_DEBUG_DIR": "relative/debug"}):
            with self.assertRaises(ValueError):
                debug_artifacts.save_debug_text(kind="payload", suffix=".json", text="private")
        with tempfile.TemporaryDirectory() as parent:
            directory = Path(parent).resolve() / "debug"
            with patch.dict(
                os.environ,
                {
                    "REPORT_DEBUG_DIR": str(directory),
                    "REPORT_DEBUG_MAX_FILES": "2",
                    "REPORT_DEBUG_MAX_AGE_SECONDS": "3600",
                },
            ):
                paths = [
                    debug_artifacts.save_debug_text(kind="payload", suffix=".json", text=str(i))
                    for i in range(3)
                ]
                oldest = Path(paths[-1])
                os.utime(oldest, (0, 0))
                newest = debug_artifacts.save_debug_text(
                    kind="payload",
                    suffix=".json",
                    text="fresh",
                )
            existing = list(directory.iterdir())
            self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)
            self.assertEqual(len(existing), 2)
            self.assertFalse(oldest.exists())
            self.assertTrue(Path(newest).exists())
            self.assertTrue(all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in existing))

    def test_debug_artifact_cleanup_is_race_safe_and_retention_is_bounded(self):
        with tempfile.TemporaryDirectory() as parent:
            directory = Path(parent).resolve() / "debug"
            environment = {
                "REPORT_DEBUG_DIR": str(directory),
                "REPORT_DEBUG_MAX_FILES": "2",
                "REPORT_DEBUG_MAX_AGE_SECONDS": "3600",
            }

            def save_many(worker: int):
                return [
                    debug_artifacts.save_debug_text(
                        kind="payload",
                        suffix=".json",
                        text=f"{worker}-{index}",
                    )
                    for index in range(100)
                ]

            with patch.dict(os.environ, environment), ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(save_many, range(2)))

            self.assertEqual(len(results), 2)
            remaining = list(directory.glob(f"{debug_artifacts.DEBUG_PREFIX}*"))
            self.assertEqual(len(remaining), 2)

    def test_debug_directory_rejects_symlink_parent_and_kind_traversal(self):
        with tempfile.TemporaryDirectory() as parent:
            parent_path = Path(parent).resolve()
            target = parent_path / "target"
            target.mkdir()
            symlink = parent_path / "linked"
            symlink.symlink_to(target, target_is_directory=True)
            configured = symlink / "debug"
            with patch.dict(os.environ, {"REPORT_DEBUG_DIR": str(configured)}):
                with self.assertRaises(ValueError):
                    debug_artifacts.save_debug_text(
                        kind="payload",
                        suffix=".json",
                        text="private",
                    )
            self.assertFalse((target / "debug").exists())

            safe_directory = parent_path / "safe" / "debug"
            with patch.dict(os.environ, {"REPORT_DEBUG_DIR": str(safe_directory)}):
                with self.assertRaises(ValueError):
                    debug_artifacts.save_debug_text(
                        kind="../../escape",
                        suffix=".json",
                        text="private",
                    )
            self.assertEqual(list(parent_path.glob("escape*")), [])

            traversing_directory = parent_path / "safe" / ".." / "outside"
            with patch.dict(os.environ, {"REPORT_DEBUG_DIR": str(traversing_directory)}):
                with self.assertRaises(ValueError):
                    debug_artifacts.save_debug_text(
                        kind="payload",
                        suffix=".json",
                        text="private",
                    )
            self.assertFalse((parent_path / "outside").exists())


class ComposeIsolationTests(unittest.TestCase):
    def test_proxy_and_reporter_use_dedicated_internal_networks(self):
        compose = (PROJECT_ROOT / "compose.yml").read_text(encoding="utf-8")
        xray = compose.split("  xray-client:", 1)[1].split("\n  migrate:", 1)[0]
        bot = compose.split("  bot:", 1)[1].split("\n  reporter:", 1)[0]
        reporter = compose.split("  reporter:", 1)[1].split("\nvolumes:", 1)[0]
        self.assertIn("bot_proxy_internal:", compose)
        self.assertIn("bot_reporter_internal:", compose)
        self.assertIn("internal: true", compose)
        self.assertIn("      - bot_proxy_internal", xray)
        self.assertIn("      - xray_egress", xray)
        self.assertNotIn("      - default", xray)
        self.assertNotIn("ports:", xray)
        self.assertIn("      - bot_proxy_internal", bot)
        self.assertIn("      - bot_reporter_internal", bot)
        self.assertIn("      - bot_reporter_internal", reporter)


if __name__ == "__main__":
    unittest.main()
