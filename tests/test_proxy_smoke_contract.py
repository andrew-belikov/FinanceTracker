import ast
from copy import deepcopy
import json
import os
from pathlib import Path
import unittest
from unittest import mock


PROJECT_ROOT = Path(__file__).resolve().parents[1]
PROXY_SMOKE_FILE = PROJECT_ROOT / "src" / "financetracker" / "bot" / "proxy_smoke.py"


def load_proxy_smoke_symbols():
    module_ast = ast.parse(PROXY_SMOKE_FILE.read_text(encoding="utf-8"))
    selected = []
    for node in module_ast.body:
        if isinstance(node, ast.FunctionDef) and node.name in {
            "build_telegram_probe_url",
            "probe_telegram",
        }:
            copied = deepcopy(node)
            copied.returns = None
            for arg in copied.args.args:
                arg.annotation = None
            selected.append(copied)
    namespace = {"os": os, "httpx": mock.Mock()}
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(PROXY_SMOKE_FILE), "exec"), namespace)
    return namespace


class FakeResponse:
    def __init__(self, status_code, payload=None, *, json_error=None):
        self.status_code = status_code
        self._payload = payload
        self._json_error = json_error

    def json(self):
        if self._json_error is not None:
            raise self._json_error
        return self._payload


class ProxySmokeContractTests(unittest.TestCase):
    def setUp(self):
        self.symbols = load_proxy_smoke_symbols()

    def run_probe(self, response):
        client = mock.MagicMock()
        client.__enter__.return_value.get.return_value = response
        self.symbols["httpx"].Client.return_value = client
        return self.symbols["probe_telegram"](timeout=1.0, proxy_url=None)

    def test_only_http_200_with_json_ok_true_is_success(self):
        self.assertEqual(self.run_probe(FakeResponse(200, {"ok": True}))[0], True)
        self.assertEqual(self.run_probe(FakeResponse(401, {"ok": False}))[0], False)
        self.assertEqual(self.run_probe(FakeResponse(200, {"ok": False}))[0], False)
        self.assertEqual(self.run_probe(FakeResponse(200, []))[0], False)

    def test_invalid_json_is_failure_without_response_body_in_details(self):
        ok, details = self.run_probe(
            FakeResponse(200, json_error=json.JSONDecodeError("bad", "private payload", 0))
        )

        self.assertFalse(ok)
        self.assertNotIn("private payload", details)

    def test_invalid_proxy_does_not_attempt_direct_telegram(self):
        from financetracker.bot import proxy_smoke
        for endpoint in ("", "http://example.invalid", "socks5h://localhost:bad"):
            with (
                self.subTest(endpoint=endpoint),
                mock.patch.dict(os.environ, {"BOT_PROXY_ENABLED": "true", "BOT_PROXY_ENDPOINT": endpoint}),
                mock.patch.object(proxy_smoke, "validate_database_credentials"),
                mock.patch.object(proxy_smoke, "probe_telegram") as probe,
            ):
                self.assertEqual(proxy_smoke.collect_results()[0], 1)
                probe.assert_not_called()

    def test_entrypoint_blocks_malformed_proxy_before_logging_or_network(self):
        from financetracker.bot import entrypoint
        invalid = "socks5h://example.invalid:1080?private"
        with (
            mock.patch.dict(os.environ, {"BOT_PROXY_ENABLED": "true", "BOT_PROXY_ENDPOINT": invalid}),
            mock.patch.object(entrypoint, "clear_bot_ready_state"),
            mock.patch.object(entrypoint, "validate_database_credentials"),
            mock.patch.object(entrypoint, "logger") as logger,
            mock.patch.object(entrypoint, "wait_for_proxy_endpoint") as wait,
            mock.patch.object(entrypoint, "run_startup_smoke") as smoke,
        ):
            self.assertEqual(entrypoint.main(), 1)
            wait.assert_not_called()
            smoke.assert_not_called()
            self.assertNotIn(invalid, repr(logger.mock_calls))

    def test_probe_does_not_log_request_urls_on_failure(self):
        client = mock.MagicMock()
        client.__enter__.return_value.get.side_effect = OSError("private request URL")
        self.symbols["httpx"].Client.return_value = client
        result = self.symbols["probe_telegram"](timeout=1, proxy_url="socks5h://example.invalid:1080")
        self.assertEqual(result, (False, "OSError"))

    def test_shared_proxy_failure_never_retries_direct(self):
        from financetracker.bot import proxy_smoke
        endpoint = "socks5h://vpn-financetracker:1080"
        with (
            mock.patch.dict(os.environ, {"BOT_PROXY_ENABLED": "true", "BOT_PROXY_ENDPOINT": endpoint,
                                         "HTTPS_PROXY": "http://example.invalid"}),
            mock.patch.object(proxy_smoke, "validate_database_credentials"),
            mock.patch.object(proxy_smoke, "probe_tcp", return_value=(True, "ok")),
            mock.patch.object(proxy_smoke, "probe_telegram", return_value=(False, "failed")) as probe,
        ):
            self.assertEqual(proxy_smoke.collect_results()[0], 1)
            probe.assert_called_once_with(timeout=15.0, proxy_url=endpoint)

    def test_entrypoint_stops_before_polling_when_smoke_fails(self):
        entrypoint_file = PROJECT_ROOT / "src" / "financetracker" / "bot" / "entrypoint.py"
        entrypoint_ast = ast.parse(entrypoint_file.read_text(encoding="utf-8"))
        main_node = next(
            node
            for node in entrypoint_ast.body
            if isinstance(node, ast.FunctionDef) and node.name == "main"
        )
        main_source = ast.get_source_segment(
            entrypoint_file.read_text(encoding="utf-8"),
            main_node,
        )

        self.assertIn("smoke_exit_code = run_startup_smoke()", main_source)
        self.assertRegex(main_source, r"if smoke_exit_code != 0:[\s\S]+return smoke_exit_code")
        self.assertLess(main_source.index("run_startup_smoke()"), main_source.index("run_bot_process()"))


if __name__ == "__main__":
    unittest.main()
