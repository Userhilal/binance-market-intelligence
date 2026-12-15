"""File integrity checks that run without network access or market data."""
import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from ingestion.batch.download_historical import atomic_output
from tests.audit_historical import verify_archive


class HistoricalIngestionTest(unittest.TestCase):
    def test_interruption_does_not_publish_incomplete_file(self):
        with TemporaryDirectory() as tmp:
            destination = Path(tmp) / "monthly.zip"
            destination.write_bytes(b"original")
            with self.assertRaises(InterruptedError):
                with atomic_output(destination) as pending:
                    pending.write(b"incomplete")
                    raise InterruptedError
            self.assertEqual(destination.read_bytes(), b"original")
            with atomic_output(destination) as pending:
                pending.write(b"complete")
            self.assertEqual(destination.read_bytes(), b"complete")

    def test_mismatched_zip_or_csv_is_rejected(self):
        with TemporaryDirectory() as tmp:
            archive = Path(tmp) / "archive.zip"
            csv_path = archive.with_suffix(".csv")
            checksum = archive.with_suffix(".zip.CHECKSUM")
            with ZipFile(archive, "w") as zipped:
                zipped.writestr(csv_path.name, b"original")
            checksum.write_text(hashlib.sha256(archive.read_bytes()).hexdigest())
            csv_path.write_bytes(b"original")
            self.assertTrue(verify_archive(archive, checksum))
            for altered in (b"orig", b"tampered", b"original+"):
                csv_path.write_bytes(altered)
                self.assertFalse(verify_archive(archive, checksum))
            csv_path.write_bytes(b"original")
            checksum.write_text("0" * 64)
            self.assertFalse(verify_archive(archive, checksum))


if __name__ == "__main__":
    unittest.main()
