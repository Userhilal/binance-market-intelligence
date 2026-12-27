"""Recover real Binance trades missed while the WebSocket was disconnected.

Trade IDs are contiguous per market, so a jump in IDs identifies exactly which
trades were missed. They are read from Binance's public historicalTrades
endpoint (no API key) and keep a distinct source label. Nothing is estimated:
a gap that cannot be recovered completely stays a gap.
"""
from __future__ import annotations

import http.client
import json
import logging
import time
import urllib.error
import urllib.request
from typing import Any, Callable

from confluent_kafka import Consumer, TopicPartition

from streaming.common.trade_event import SUPPORTED_SYMBOLS, normalize_rest_trade

LOG = logging.getLogger("binance_gap_fill")
REST_URL = "https://api.binance.com/api/v3/historicalTrades"
PAGE = 1000
# 100 pages x weight 25 per market stays below Binance's 6000 weight per minute.
MAX_GAP_TRADES = 100_000


def _get(query: str) -> list[dict[str, Any]]:
    url = f"{REST_URL}?{query}"
    for attempt in range(5):
        try:
            with urllib.request.urlopen(url, timeout=15) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            # Never insist after a rate-limit answer.
            if exc.code in (403, 418, 429, 451) or attempt == 4:
                raise
        except (OSError, http.client.HTTPException):
            if attempt == 4:
                raise
        time.sleep(2 ** attempt)
    raise AssertionError("unreachable")


def fetch_page(symbol: str, from_id: int) -> list[dict[str, Any]]:
    return _get(f"symbol={symbol}&fromId={from_id}&limit={PAGE}")


def latest_id(symbol: str) -> int:
    return int(_get(f"symbol={symbol}&limit=1")[-1]["id"])


def missing_trades(
    symbol: str,
    after_id: int,
    before_id: int | None = None,
    fetch: Callable[[str, int], list[dict[str, Any]]] = fetch_page,
    latest: Callable[[str], int] = latest_id,
) -> list[dict[str, Any]]:
    """Return every trade with after_id < id < before_id (or up to the latest)."""
    # Measure the gap first: a hopeless one must not spend 100 requests per market.
    missing = (latest(symbol) if before_id is None else before_id - 1) - after_id
    if missing > MAX_GAP_TRADES:
        raise ValueError(f"{symbol}: {missing} missing trades, above the limit of {MAX_GAP_TRADES}")
    events: list[dict[str, Any]] = []
    expected = after_id + 1
    while before_id is None or expected < before_id:
        page = fetch(symbol, expected)
        for row in page:
            if before_id is not None and row["id"] >= before_id:
                return events
            if row["id"] != expected:
                raise ValueError(f"{symbol}: expected trade {expected}, Binance returned {row['id']}")
            events.append(normalize_rest_trade(symbol, row))
            expected += 1
        if len(events) > MAX_GAP_TRADES:
            raise ValueError(f"{symbol}: gap exceeds {MAX_GAP_TRADES} trades")
        if len(page) < PAGE:
            if before_id is not None and expected < before_id:
                raise ValueError(f"{symbol}: Binance returned an incomplete range")
            break
    return events


def recover(last_ids: dict[str, int]) -> list[dict[str, Any]]:
    """Fetch what each market missed, ordered by time across both markets.

    The order matters: one market published far ahead of the other would advance
    Spark's watermark and make the remaining recovered trades late.
    """
    events: list[dict[str, Any]] = []
    for symbol, last_id in last_ids.items():
        try:
            events.extend(missing_trades(symbol, last_id))
        except (OSError, ValueError, KeyError, http.client.HTTPException) as exc:
            # One market that cannot be recovered must not discard the other.
            LOG.error("Gap not recovered: %s", exc)
    return sorted(events, key=lambda e: (e["trade_time_ms"], e["symbol"], e["trade_id"]))


def last_published_ids(bootstrap_servers: str, topic: str, partitions: list[int], depth: int = 2000) -> dict[str, int]:
    """Read the tail of the topic so that a restarted producer resumes where it stopped."""
    consumer = Consumer({"bootstrap.servers": bootstrap_servers, "group.id": "binance-gap-fill-reader",
                         "enable.auto.commit": False, "enable.partition.eof": True})
    result: dict[str, int] = {}
    try:
        for partition in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
            if high <= low:
                continue
            consumer.assign([TopicPartition(topic, partition, max(low, high - depth))])
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                message = consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    break  # End of partition.
                event = json.loads(message.value())
                if event.get("symbol") in SUPPORTED_SYMBOLS:
                    result[event["symbol"]] = max(result.get(event["symbol"], -1), int(event["trade_id"]))
                if message.offset() >= high - 1:
                    break
    finally:
        consumer.close()
    return result
