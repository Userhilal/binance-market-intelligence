#!/usr/bin/env python3
"""Read and validate real trade events from the Phase 6 Kafka topic."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka import Consumer, KafkaException
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-count", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--topic", default=None)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.expected_count < 1 or args.timeout <= 0:
        raise ValueError("expected-count and timeout must be positive")

    load_dotenv(ROOT_DIR / ".env", override=False)
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    topic = args.topic or os.getenv(
        "KAFKA_TOPIC_REALTIME", "binance.trades.realtime.v1"
    )

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"binance-phase6-verifier-{uuid.uuid4().hex[:10]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "client.id": "binance-phase6-verifier",
        }
    )

    received = 0
    symbols: set[str] = set()
    deadline = time.monotonic() + args.timeout
    consumer.subscribe([topic])
    print(f"Reading up to {args.expected_count} message(s) from {topic!r}...")

    try:
        while received < args.expected_count and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            payload = json.loads(message.value().decode("utf-8"))
            if payload.get("event_type") != "trade":
                raise ValueError("Unexpected event_type in Kafka message")
            if payload.get("symbol") not in {"BTCUSDT", "ETHUSDT"}:
                raise ValueError(f"Unexpected symbol: {payload.get('symbol')!r}")

            received += 1
            symbols.add(payload["symbol"])
            print(
                json.dumps(
                    {
                        "number": received,
                        "symbol": payload["symbol"],
                        "trade_id": payload["trade_id"],
                        "price": payload["price"],
                        "quantity": payload["quantity"],
                        "trade_time_ms": payload["trade_time_ms"],
                        "partition": message.partition(),
                        "offset": message.offset(),
                    },
                    ensure_ascii=False,
                )
            )
    finally:
        consumer.close()

    print(f"Received: {received}; symbols observed: {sorted(symbols)}")
    if received < args.expected_count:
        print("KAFKA_MESSAGE_CHECK_INCOMPLETE", file=sys.stderr)
        return 2
    print("KAFKA_REAL_TRADE_MESSAGES_VERIFIED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
