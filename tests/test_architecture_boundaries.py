import ast
from importlib.util import resolve_name
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1] / "src" / "financetracker"


def imported_financetracker_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    package = ".".join(("financetracker", *path.relative_to(ROOT).parent.parts))
    return internal_imports(tree, package)


def internal_imports(tree: ast.AST, package: str) -> set[str]:
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            base = resolve_name("." * node.level + (node.module or ""), package)
            modules.add(base)
            modules.update(f"{base}.{item.name}" for item in node.names)
        elif isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
    return {module for module in modules if module.startswith("financetracker.")}


class ArchitectureBoundaryTests(unittest.TestCase):
    def assert_package_does_not_import(self, package: str, forbidden: tuple[str, ...]):
        for path in (ROOT / package).rglob("*.py"):
            offenders = sorted(
                module for module in imported_financetracker_modules(path)
                if any(module == prefix or module.startswith(prefix + ".") for prefix in forbidden)
            )
            self.assertEqual(offenders, [], msg=f"{path.relative_to(ROOT)}: {offenders}")

    def test_aliases_relative_and_nested_imports_are_checked(self):
        for statement in (
            "from ...bot import queries as q", "from financetracker.bot import queries",
            "import financetracker.bot.queries as q", "from financetracker.bot.queries import get_income_for_period",
        ):
            self.assertIn("financetracker.bot.queries", internal_imports(ast.parse(statement), "financetracker.domain.inner"))
        self.assertIn("financetracker.bot", internal_imports(ast.parse("from financetracker import bot"), "financetracker.domain"))
        self.assertFalse(internal_imports(ast.parse("from sqlalchemy import text"), "financetracker.database"))

    def test_shared_and_infrastructure_packages_have_no_product_imports(self):
        for package in ("database", "config", "xray"):
            self.assert_package_does_not_import(package, ("financetracker.bot", "financetracker.tracker", "financetracker.reporting"))
        self.assert_package_does_not_import("common", ("financetracker.domain", "financetracker.config", "financetracker.xray"))
        self.assert_package_does_not_import("domain", ("financetracker.config", "financetracker.xray"))
        for package in ("bot", "tracker", "reporting", "database", "config"):
            self.assert_package_does_not_import(package, ("financetracker.xray",))

    def test_financial_readers_do_not_resort_unique_operation_history(self):
        import re
        for path in ROOT.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            self.assertIsNone(re.search(r"(?is)DISTINCT\s+ON\s*\([^)]*operation_id", source), path)

    def test_common_and_domain_are_product_layer_independent(self):
        forbidden = ("financetracker.bot", "financetracker.tracker", "financetracker.reporting", "financetracker.database")
        self.assert_package_does_not_import("common", forbidden)
        self.assert_package_does_not_import("domain", forbidden)

    def test_provider_is_independent_of_application_processes(self):
        for package in ("tracker","bot","reporting","xray","common","database","domain","config"):
            self.assert_package_does_not_import(package, ("financetracker.provider",))
        self.assert_package_does_not_import("provider", ("financetracker.bot", "financetracker.tracker", "financetracker.reporting", "financetracker.xray"))

    def test_product_packages_are_peer_independent(self):
        self.assert_package_does_not_import("tracker", ("financetracker.bot", "financetracker.reporting"))
        self.assert_package_does_not_import("reporting", ("financetracker.bot", "financetracker.tracker"))
        self.assert_package_does_not_import("bot", ("financetracker.reporting", "financetracker.tracker"))

    def test_compatibility_exports_do_not_acquire_new_consumers(self):
        allowed = {
            "financetracker.bot.queries": {"bot/charts.py"},
            "financetracker.bot.jobs": {"bot/bot.py"},
            "financetracker.bot.sql": {"bot/notification_repository.py"},
            "financetracker.bot.services": set(),
            "financetracker.tracker.legacy_api": set(),
        }
        for path in ROOT.rglob("*.py"):
            for name in imported_financetracker_modules(path):
                for facade, owners in allowed.items():
                    if name == facade or name.startswith(facade + "."):
                        self.assertIn(path.relative_to(ROOT).as_posix(), owners, facade)

    def test_bot_service_owners_do_not_import_queries_facade(self):
        for name in (
            "performance_service.py",
            "summary_service.py",
            "year_summary_service.py",
            "alerts_service.py",
        ):
            modules = imported_financetracker_modules(ROOT / "bot" / name)
            self.assertNotIn("financetracker.bot.queries", modules, msg=name)
