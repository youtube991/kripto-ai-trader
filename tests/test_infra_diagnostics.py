import unittest
from infra_diagnostics import build_storage_report


class InfrastructureDiagnosticsTests(unittest.TestCase):
    def test_postgres_is_reported_as_managed_but_backup_is_still_required(self):
        report = build_storage_report("postgresql", 4096, {"trades": 12, "market_candles": 99}, 120.5, "18")
        self.assertEqual(report["backend"], "postgresql")
        self.assertEqual(report["durability_class"], "managed_database")
        self.assertEqual(report["table_rows"]["trades"], 12)
        self.assertTrue(any("backup" in warning.lower() for warning in report["warnings"]))
        self.assertFalse(report["credentials_exposed"])
        self.assertFalse(report["trading_actions_performed"])

    def test_sqlite_warns_about_local_filesystem_durability(self):
        report = build_storage_report("sqlite", 100, {"trades": -1}, -10)
        self.assertEqual(report["durability_class"], "local_filesystem_unverified")
        self.assertEqual(report["table_rows"]["trades"], 0)
        self.assertTrue(report["warnings"])


if __name__ == "__main__":
    unittest.main()
