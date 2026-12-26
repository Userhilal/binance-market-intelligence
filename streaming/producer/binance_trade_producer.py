#!/usr/bin/env python3
"""Stream real Binance Spot trades for BTCUSDT/ETHUSDT into Kafka."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import websockets
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv
from websockets.exceptions import WebSocketException

ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))
from streaming.common.trade_event import normalize_trade_event  # noqa: E402
from streaming.producer import gap_fill  # noqa: E402

LOG = logging.getLogger("binance_trade_producer")


def quarantine_message(raw_message: str | bytes, reason: str) -> None:
    """Preserve malformed messages rejected before the valid-trades Kafka topic."""
    file = ROOT_DIR / "data/bronze/quarantine/websocket.jsonl"
    file.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(raw_message, bytes):
        raw_message = raw_message.decode("utf-8", errors="replace")
    record = {"received_at_utc": datetime.now(timezone.utc).isoformat(),
              "reason": reason, "raw_message": raw_message}
    with file.open("a", encoding="utf-8") as output:
        output.write(json.dumps(record) + "\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish real Binance Spot trade events to the configured Kafka topic."
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=0,
        help="Stop after enqueueing this many valid trades (0 = run continuously).",
    )
    parser.add_argument(
        "--log-every",
        type=int,
        default=100,
        help="Log delivery progress every N successfully delivered events.",
    )
    parser.add_argument(
        "--symbols",
        default=None,
        help="Comma-separated symbols. Defaults to BINANCE_SYMBOLS or BTCUSDT,ETHUSDT.",
    )
    return parser.parse_args()


def configure_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def validate_topic(bootstrap_servers: str, topic: str) -> list[int]:
    admin = AdminClient(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "binance-phase6-topic-check",
        }
    )
    metadata = admin.list_topics(timeout=10)
    if topic not in metadata.topics:
        raise RuntimeError(
            f"Kafka topic {topic!r} does not exist. Create it before starting the producer."
        )
    topic_metadata = metadata.topics[topic]
    if topic_metadata.error is not None:
        raise RuntimeError(f"Kafka topic metadata error: {topic_metadata.error}")
    LOG.info(
        "Kafka ready | brokers=%d | topic=%s | partitions=%d",
        len(metadata.brokers),
        topic,
        len(topic_metadata.partitions),
    )
    return sorted(topic_metadata.partitions)


async def run() -> int:
    args = parse_args()
    configure_logging()
    load_dotenv(ROOT_DIR / ".env", override=False)

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    topic = os.getenv("KAFKA_TOPIC_REALTIME", "binance.trades.realtime.v1")
    base_url = os.getenv("BINANCE_WS_BASE_URL", "wss://stream.binance.com:443")
    configured_symbols = args.symbols or os.getenv("BINANCE_SYMBOLS", "BTCUSDT,ETHUSDT")
    symbols = [item.strip().upper() for item in configured_symbols.split(",") if item.strip()]

    if not symbols or any(symbol not in {"BTCUSDT", "ETHUSDT"} for symbol in symbols):
        raise ValueError("BINANCE_SYMBOLS must contain BTCUSDT and/or ETHUSDT only")
    if args.max_messages < 0 or args.log_every < 1:
        raise ValueError("--max-messages must be >= 0 and --log-every must be >= 1")

    partitions = validate_topic(bootstrap_servers, topic)

    streams = "/".join(f"{symbol.lower()}@trade" for symbol in symbols)
    websocket_url = f"{base_url.rstrip('/')}/stream?streams={streams}"

    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "binance-spot-trade-producer",
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 20,
            "message.timeout.ms": 120000,
        }
    )

    state: dict[str, int] = {"enqueued": 0, "delivered": 0, "failed": 0}
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_stop(signum: int, _frame: Any) -> None:
        LOG.info("Stop requested (signal %s)", signum)
        loop.call_soon_threadsafe(stop_event.set)

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, request_stop)
        except (AttributeError, ValueError):
            pass

    def on_delivery(error: Any, message: Any) -> None:
        if error is not None:
            state["failed"] += 1
            LOG.error("Kafka delivery failed: %s", error)
            return
        state["delivered"] += 1
        if state["delivered"] % args.log_every == 0:
            LOG.info(
                "Delivered=%d | topic=%s | partition=%d | offset=%d",
                state["delivered"],
                message.topic(),
                message.partition(),
                message.offset(),
            )

    last_ids = {symbol: trade_id for symbol, trade_id in gap_fill.last_published_ids(
        bootstrap_servers, topic, partitions).items() if symbol in symbols}

    def publish(event: dict[str, Any]) -> None:
        payload = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                producer.produce(topic=topic, key=event["symbol"].encode("utf-8"),
                                 value=payload, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.5)
        state["enqueued"] += 1
        last_ids[event["symbol"]] = event["trade_id"]
        producer.poll(0)

    async def fill(reason: str, fetch: Any, *fetch_args: Any) -> None:
        try:
            missed = await asyncio.to_thread(fetch, *fetch_args)
        except (OSError, ValueError, KeyError) as exc:
            LOG.error("Gap not recovered (%s): %s", reason, exc)
            return
        for item in missed:
            publish(item)
        if missed:
            LOG.info("Recovered %d missed trades (%s)", len(missed), reason)

    reconnect_delay = 1.0
    LOG.info(
        "Starting Binance stream | symbols=%s | topic=%s | broker=%s",
        ",".join(symbols),
        topic,
        bootstrap_servers,
    )
    LOG.info("WebSocket URL: %s", websocket_url)

    try:
        while not stop_event.is_set():
            try:
                async with websockets.connect(
                    websocket_url,
                    open_timeout=20,
                    close_timeout=10,
                    ping_interval=20,
                    ping_timeout=60,
                    max_queue=2048,
                    max_size=2**20,
                ) as websocket:
                    LOG.info("Connected to Binance Spot WebSocket")
                    reconnect_delay = 1.0
                    # Live events queue in the socket meanwhile; known IDs are skipped below.
                    await fill("reconnection", gap_fill.recover, dict(last_ids))

                    while not stop_event.is_set():
                        try:
                            raw_message = await asyncio.wait_for(
                                websocket.recv(), timeout=1.0
                            )
                        except asyncio.TimeoutError:
                            producer.poll(0)
                            continue

                        try:
                            envelope = json.loads(raw_message)
                            event = normalize_trade_event(envelope)
                        except (ValueError, TypeError) as exc:
                            quarantine_message(raw_message, str(exc))
                            LOG.warning("Quarantined invalid WebSocket message: %s", exc)
                            continue

                        if event is None:
                            continue

                        last_id = last_ids.get(event["symbol"])
                        if last_id is not None:
                            if event["trade_id"] <= last_id:
                                continue  # Already published by the recovery above.
                            if event["trade_id"] > last_id + 1:
                                await fill("ID jump", gap_fill.missing_trades,
                                           event["symbol"], last_id, event["trade_id"])
                        publish(event)

                        if args.max_messages and state["enqueued"] >= args.max_messages:
                            LOG.info("Reached --max-messages=%d", args.max_messages)
                            stop_event.set()
                            break

            except (WebSocketException, OSError, asyncio.TimeoutError) as exc:
                if stop_event.is_set():
                    break
                LOG.warning(
                    "WebSocket disconnected: %s. Reconnecting in %.1fs",
                    exc,
                    reconnect_delay,
                )
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=reconnect_delay)
                except asyncio.TimeoutError:
                    pass
                reconnect_delay = min(reconnect_delay * 2, 60.0)

    finally:
        LOG.info("Flushing Kafka producer...")
        remaining = producer.flush(30)
        if remaining:
            LOG.error("%d Kafka message(s) remained undelivered after flush", remaining)
        LOG.info(
            "Producer stopped | enqueued=%d | delivered=%d | failed=%d | remaining=%d",
            state["enqueued"],
            state["delivered"],
            state["failed"],
            remaining,
        )

    return 1 if state["failed"] or remaining else 0


def main() -> int:
    try:
        return asyncio.run(run())
    except KeyboardInterrupt:
        LOG.info("Interrupted by user")
        return 130
    except Exception:
        LOG.exception("Producer failed")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
