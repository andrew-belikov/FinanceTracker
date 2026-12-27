from pathlib import Path
import re
import unittest


PROJECT_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_TEXT = (PROJECT_ROOT / "compose.yml").read_text(encoding="utf-8")
OLLAMA_OVERRIDE_TEXT = (PROJECT_ROOT / "compose.ollama.yml").read_text(encoding="utf-8")


class ComposeHealthcheckContractTests(unittest.TestCase):
    def service_block(self, service_name, next_service_name):
        pattern = rf"(?ms)^  {re.escape(service_name)}:\n(.*?)(?=^  {re.escape(next_service_name)}:\n)"
        match = re.search(pattern, COMPOSE_TEXT)
        self.assertIsNotNone(match)
        return match.group(1)

    def test_tracker_has_process_healthcheck(self):
        tracker = self.service_block("tracker", "bot")
        self.assertIn("healthcheck:", tracker)
        self.assertIn("financetracker-tracker-healthcheck", tracker)
        self.assertIn("TRACKER_READY_FILE", tracker)
        self.assertIn("TRACKER_READY_MAX_AGE_SECONDS", tracker)

    def test_bot_has_process_healthcheck_and_uses_external_socks(self):
        bot = self.service_block("bot", "reporter")
        self.assertIn("healthcheck:", bot)
        self.assertIn("financetracker-bot-healthcheck", bot)
        self.assertIn("BOT_READY_FILE", bot)
        self.assertIn("BOT_READY_MAX_AGE_SECONDS", bot)
        self.assertNotIn("xray-client", COMPOSE_TEXT)
        self.assertIn("BOT_PROXY_ENDPOINT: socks5h://vpn-financetracker:1080", bot)
        self.assertIn('BOT_PROXY_ENABLED: "true"', bot)
        self.assertIn('JOBQUEUE_SMOKE_TEST_ON_START: "false"', bot)

    def test_ollama_network_is_opt_in(self):
        reporter = COMPOSE_TEXT.split("  reporter:\n", 1)[1].split("\nvolumes:\n", 1)[0]
        self.assertNotIn("localllm_localllm", reporter)
        self.assertIn("localllm_localllm", OLLAMA_OVERRIDE_TEXT)
        self.assertIn("external: true", OLLAMA_OVERRIDE_TEXT)


if __name__ == "__main__":
    unittest.main()
