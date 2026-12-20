import tempfile
import unittest
from pathlib import Path
from scripts.restore_archived_rf import validate_archive, restore


class RestoreSafetyTests(unittest.TestCase):
    def test_metadata_only_archive_never_publishes(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = root / 'source'
            (source / 'stages/1_RandomForestClassifier_x/metadata').mkdir(parents=True)
            destination, report = root / 'active', root / 'report.json'
            with self.assertRaisesRegex(ValueError, 'missing tree data'):
                restore(source, root / 'absent.json', destination, report)
            self.assertFalse(destination.exists())
            self.assertFalse(report.exists())

    def test_existing_destination_is_preserved(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            destination = root / 'active'
            destination.mkdir()
            marker = destination / 'keep'
            marker.write_text('existing')
            with self.assertRaisesRegex(ValueError, 'Refusing to overwrite'):
                restore(root / 'absent', root / 'absent.json', destination, root / 'report')
            self.assertEqual(marker.read_text(), 'existing')
