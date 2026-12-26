"""Normalize Binance Spot raw trade stream messages for Kafka."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from typing import Any

SUPPORTED_SYMBOLS = frozenset({"BTCUSDT", "ETHUSDT"})
WEBSOCKET_SOURCE = "binance_spot_websocket"
GAP_FILL_SOURCE = "binance_spot_rest_gapfill"
LIVE_SOURCES = (WEBSOCKET_SOURCE, GAP_FILL_SOURCE)


def _positive_decimal_text(value: Any, field_name: str) -> str:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"Invalid {field_name}: {value!r}") from exc
    if not number.is_finite() or number <= 0:
        raise ValueError(f"{field_name} must be a finite positive number")
    if number.adjusted() >= 20 or number.as_tuple().exponent < -18:
        raise ValueError(f"{field_name} must fit DECIMAL(38,18) exactly")
    return format(number, "f")


def _integer(value: Any) -> int:
    # int(True) and int(1.9) silently create plausible but incorrect IDs.
    if type(value) is int or (isinstance(value, str) and value.isascii() and value.isdecimal()):
        return int(value)
    raise ValueError("Expected an integer or a decimal integer string")


def normalize_rest_trade(symbol: str, row: dict[str, Any]) -> dict[str, Any]:
    """Normalize one official historicalTrades row recovered after a disconnection."""
    # REST rows carry no push time, so the trade time is used for both fields.
    event = normalize_trade_event({"data": {
        "e": "trade", "E": row["time"], "T": row["time"], "s": symbol, "t": row["id"],
        "p": row["price"], "q": row["qty"], "m": row["isBuyerMaker"]}})
    assert event is not None
    return event | {"source": GAP_FILL_SOURCE, "stream": f"{symbol.lower()}@historicalTrades", "raw_event": row}


def normalize_trade_event(
    envelope: dict[str, Any],
    received_at: datetime | None = None,
) -> dict[str, Any] | None:
    """Return a normalized trade event, or None for non-trade control events.

    Binance combined streams wrap the raw event in {"stream": ..., "data": ...}.
    Price and quantity remain decimal strings to avoid binary-float precision loss.
    """
    if not isinstance(envelope, dict):
        raise ValueError("WebSocket envelope must be a JSON object")

    data = envelope.get("data")
    if not isinstance(data, dict):
        raise ValueError("Combined-stream envelope has no object-valued 'data'")

    if data.get("e") != "trade":
        return None

    symbol = str(data.get("s", "")).upper()
    if symbol not in SUPPORTED_SYMBOLS:
        raise ValueError(f"Unsupported Binance symbol: {symbol!r}")

    try:
        trade_id = _integer(data["t"])
        event_time_ms = _integer(data["E"])
        trade_time_ms = _integer(data["T"])
        buyer_maker = data["m"]
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("Trade event is missing a valid ID/timestamp/maker flag") from exc

    if not 0 <= trade_id < 2**63:
        raise ValueError("Trade ID must fit a non-negative signed long")
    if not all(0 < t <= 253402300799999 for t in (event_time_ms, trade_time_ms)):
        raise ValueError("Expected positive millisecond timestamps through year 9999")
    if not isinstance(buyer_maker, bool):
        raise ValueError("Binance trade field 'm' must be boolean")

    price = _positive_decimal_text(data.get("p"), "price")
    quantity = _positive_decimal_text(data.get("q"), "quantity")
    with localcontext() as context:
        context.prec = 76
        product = Decimal(price) * Decimal(quantity)
        # Only discard surplus *trailing zeros*, never significant digits.
        if product.as_tuple().exponent < -18:
            product = product.normalize()
        quote_quantity = _positive_decimal_text(product, "quote_quantity")

    if received_at is None:
        received_at = datetime.now(timezone.utc)
    if received_at.tzinfo is None:
        raise ValueError("received_at must be timezone-aware")
    received_at_utc = received_at.astimezone(timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")

    stream = str(envelope.get("stream") or f"{symbol.lower()}@trade")
    if stream != f"{symbol.lower()}@trade":
        raise ValueError("Stream and trade symbol do not match")

    return {
        "schema_version": 1,
        "source": WEBSOCKET_SOURCE,
        "event_type": "trade",
        "symbol": symbol,
        "trade_id": trade_id,
        "event_time_ms": event_time_ms,
        "trade_time_ms": trade_time_ms,
        "price": price,
        "quantity": quantity,
        "quote_quantity": quote_quantity,
        "buyer_maker": buyer_maker,
        "stream": stream,
        "received_at_utc": received_at_utc,
        "raw_event": data,
    }
