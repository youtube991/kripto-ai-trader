import unittest
from ops_alerts import sanitize_alert_message


class OpsAlertSanitizationTests(unittest.TestCase):
    def test_redacts_credentials_and_signed_query_parameters(self):
        message = "api_key=abc123 token:secret-value https://host/path?signature=deadbeef"
        safe = sanitize_alert_message(message)
        self.assertNotIn("abc123", safe)
        self.assertNotIn("secret-value", safe)
        self.assertNotIn("deadbeef", safe)
        self.assertIn("[REDACTED]", safe)

    def test_alert_message_is_bounded(self):
        self.assertEqual(len(sanitize_alert_message("x" * 1000)), 400)


if __name__ == "__main__":
    unittest.main()
