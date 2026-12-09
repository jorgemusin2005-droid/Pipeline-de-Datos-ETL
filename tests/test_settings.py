import unittest
from unittest.mock import patch

from src.config import settings


class SettingsTest(unittest.TestCase):
    def test_password_required_for_database_write(self) -> None:
        for password in (None, "", "   "):
            with patch.object(settings, "MYSQL_PASSWORD", password):
                with self.assertRaises(ValueError):
                    settings.mysql_connection_properties()

    def test_tls_required(self) -> None:
        self.assertIn("sslMode=", settings.MYSQL_JDBC_URL)
        self.assertNotIn("sslMode=DISABLED", settings.MYSQL_JDBC_URL)
