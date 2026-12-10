import unittest
from tempfile import TemporaryDirectory
from pathlib import Path

from auth import require_credentials


class CredentialTest(unittest.TestCase):
    def test_placeholder_and_missing_pem_are_refused(self):
        with self.assertRaises(SystemExit) as empty:
            require_credentials("", "/no/such/kalshi.pem")
        self.assertIn("KALSHI_API_KEY_ID", str(empty.exception))
        self.assertIn("KALSHI_PEM_PATH", str(empty.exception))

        for key_id in ("your-key-id-here", "CHANGE_ME_RANDOM_LONG_TOKEN", "changeme"):
            with self.assertRaises(SystemExit) as refused:
                require_credentials(key_id, "/no/such/kalshi.pem")
            self.assertIn("placeholder", str(refused.exception))
            self.assertNotIn(key_id, str(refused.exception))

    def test_empty_pem_is_refused_and_a_real_file_is_accepted(self):
        with TemporaryDirectory() as directory:
            pem = Path(directory) / "kalshi.pem"
            pem.write_bytes(b"")
            with self.assertRaises(SystemExit) as empty:
                require_credentials("a-real-key-id", pem)
            self.assertIn("missing or empty", str(empty.exception))
            pem.write_bytes(b"not-a-real-pem")
            require_credentials("a-real-key-id", pem)
