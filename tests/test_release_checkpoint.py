import unittest
from unittest.mock import MagicMock

try:
    from machine_learning.forecast.score import release_checkpoint
except ImportError as error:  # PySpark absent on this host
    release_checkpoint = None
    MISSING = str(error)


@unittest.skipIf(release_checkpoint is None, 'PySpark not installed here')
class ReleaseCheckpointTests(unittest.TestCase):
    def test_unpersists_the_checkpointed_rdd(self):
        frame = MagicMock()
        release_checkpoint(frame)
        frame._jdf.queryExecution.return_value.analyzed.return_value.rdd.return_value.unpersist.assert_called_once_with(False)
        frame.unpersist.assert_not_called()

    def test_falls_back_without_breaking_the_batch(self):
        frame = MagicMock()
        frame._jdf.queryExecution.side_effect = RuntimeError('internal API changed')
        release_checkpoint(frame)
        frame.unpersist.assert_called_once_with()


if __name__ == '__main__':
    unittest.main()
