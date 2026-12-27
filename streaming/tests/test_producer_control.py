"""A broken optional heartbeat must never prevent Kafka producer shutdown."""
import asyncio
import tempfile
import unittest
from pathlib import Path
try:
    from streaming.producer.binance_trade_producer import watch_control
except ModuleNotFoundError as exc:  # the producer runs on Windows, not in the Spark container
    raise unittest.SkipTest(f"Producer libraries are not installed here: {exc}")

class ProducerControlTests(unittest.IsolatedAsyncioTestCase):
    async def test_stop_file_wins_when_health_write_is_locked(self):
        with tempfile.TemporaryDirectory() as folder:
            request=Path(folder)/"stop";request.touch();stop=asyncio.Event()
            def locked(_):raise PermissionError("synthetic Windows sharing violation")
            with self.assertLogs("binance_trade_producer",level="WARNING"):
                await asyncio.wait_for(watch_control(stop,request,locked,0.001),1)
            self.assertTrue(stop.is_set())

    async def test_transient_health_failure_keeps_watching(self):
        with tempfile.TemporaryDirectory() as folder:
            request=Path(folder)/"stop";stop=asyncio.Event();calls=[]
            def publish(_):
                calls.append(1)
                if len(calls)==1:
                    request.touch()
                    raise PermissionError("synthetic Windows sharing violation")
            with self.assertLogs("binance_trade_producer",level="WARNING"):
                await asyncio.wait_for(watch_control(stop,request,publish,0.001),1)
            self.assertTrue(stop.is_set())
            self.assertEqual(len(calls),2)
if __name__=="__main__":unittest.main()
