"""Regression checks for the frozen ID list and its offline reader."""
import hashlib
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "config/m1-project-ids.txt"
EVIDENCE = ROOT / "samples/m1-1000.jsonl"


class FrozenManifestTest(unittest.TestCase):
    def check_rejected(self, data, checksum, error):
        with TemporaryDirectory() as directory:
            config = Path(directory) / SOURCE.name
            config.write_bytes(data)
            config.with_suffix(".sha256").write_text(f"{checksum}  {config.name}\n", encoding="ascii")
            result = subprocess.run(
                [sys.executable, "-B", str(ROOT / "scripts/read_sample_manifest.py"),
                 str(config), "--evidence", str(EVIDENCE), "--ids"],
                capture_output=True, text=True,
            )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(error, result.stderr)
        self.assertEqual(result.stdout, "")

    def test_wrong_digest(self):
        self.check_rejected(SOURCE.read_bytes(), "0" * 64, "SHA-256")

    def test_duplicate_with_matching_digest(self):
        lines = SOURCE.read_bytes().splitlines(keepends=True)
        lines[1] = lines[0]
        data = b"".join(lines)
        self.check_rejected(data, hashlib.sha256(data).hexdigest(), "duplicate")

    def test_reordered_with_matching_digest(self):
        lines = SOURCE.read_bytes().splitlines(keepends=True)
        lines[0], lines[1] = lines[1], lines[0]
        data = b"".join(lines)
        self.check_rejected(data, hashlib.sha256(data).hexdigest(), "order differ")


if __name__ == "__main__":
    unittest.main()
