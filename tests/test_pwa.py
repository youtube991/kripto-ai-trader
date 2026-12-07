import os
import tempfile
import unittest

os.environ.pop("DATABASE_URL", None)
os.environ.setdefault("DASHBOARD_PASSWORD", "ci-test-password")
os.environ.setdefault("APP_SECRET", "ci-test-secret")
os.environ["DB_PATH"] = os.path.join(tempfile.gettempdir(), "kripto-ai-trader-pwa-test.db")

import app as trader


class PwaInstallTests(unittest.TestCase):
    def setUp(self):
        self.client = trader.app.test_client()

    def test_manifest_is_public_and_declares_native_png_icons(self):
        response = self.client.get("/manifest.webmanifest")
        self.assertEqual(response.status_code, 200)
        manifest = response.get_json()
        self.assertEqual(manifest["display"], "standalone")
        icons = {item["sizes"]: item for item in manifest["icons"]}
        self.assertEqual(icons["192x192"]["src"], "/app-icon-192.png")
        self.assertEqual(icons["512x512"]["src"], "/app-icon-512.png")

    def test_apple_home_screen_icon_is_valid_png(self):
        response = self.client.get("/app-icon-180.png")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.mimetype, "image/png")
        self.assertTrue(response.data.startswith(b"\\x89PNG\\r\\n\\x1a\\n"))

    def test_android_icons_are_valid_png(self):
        for size in (192, 512):
            with self.subTest(size=size):
                response = self.client.get(f"/app-icon-{size}.png")
                self.assertEqual(response.status_code, 200)
                self.assertTrue(response.data.startswith(b"\\x89PNG\\r\\n\\x1a\\n"))

    def test_service_worker_is_public_and_does_not_cache_private_data(self):
        response = self.client.get("/sw.js")
        self.assertEqual(response.status_code, 200)
        self.assertIn("Service-Worker-Allowed", response.headers)
        self.assertIn("Network-only", response.get_data(as_text=True))

    def test_dashboard_remains_password_protected(self):
        response = self.client.get("/")
        self.assertEqual(response.status_code, 401)


if __name__ == "__main__":
    unittest.main()
