import unittest
from ops.backup_postgres import postgres_service_config


class BackupConfigurationTests(unittest.TestCase):
    def test_connection_credentials_are_written_to_service_file_not_command_arguments(self):
        config = postgres_service_config(
            "postgresql://backup_user:p%40ss%3Aword@db.example.com:5432/trader?sslmode=require"
        )
        self.assertIn('host="db.example.com"', config)
        self.assertIn('dbname="trader"', config)
        self.assertIn('user="backup_user"', config)
        self.assertIn('password="p@ss:word"', config)
        self.assertIn('sslmode="require"', config)

    def test_invalid_or_multiline_database_url_is_rejected(self):
        with self.assertRaises(ValueError):
            postgres_service_config("https://not-postgres.example.com/db")
        with self.assertRaises(ValueError):
            postgres_service_config("postgresql://user:pass%0Aevil@db.example.com/db")


if __name__ == "__main__":
    unittest.main()
