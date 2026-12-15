
import csv
import math
import statistics
import calendar
from datetime import datetime, timezone
from pathlib import Path


# ============================================================
# CONFIGURATION
# ============================================================

CSV_PATH = Path(
    "data/raw/binance/spot/klines/1m/monthly/"
    "2026-01/BTCUSDT/BTCUSDT-1m-2026-01.csv"
)

EVENTS = [
    "2026-01-24 13:59",
    "2026-01-11 08:56",
]

WINDOWS = [5, 15, 60]

COLUMNS = [
    "open_time", "open", "high", "low", "close",
    "volume", "close_time", "quote_volume",
    "trade_count", "taker_buy_base",
    "taker_buy_quote", "ignore"
]


# ============================================================
# LOAD RAW BINANCE DATA
# ============================================================

def load_candles(path):

    candles = []

    with open(path, "r", newline="", encoding="utf-8") as file:

        reader = csv.reader(file)

        for row in reader:

            if len(row) != 12:
                raise ValueError(
                    f"Invalid CSV row: {len(row)} columns"
                )

            candle = dict(zip(COLUMNS, row))

            for key in COLUMNS:
                if key != "open_time" and key != "close_time":
                    candle[key] = float(candle[key])

            candle["open_time"] = int(candle["open_time"])
            candle["close_time"] = int(candle["close_time"])

            candles.append(candle)

    candles.sort(key=lambda x: x["open_time"])

    return candles


# ============================================================
# TIMESTAMP CONVERSION
# ============================================================

def to_microseconds(date_string):

    dt = datetime.strptime(
        date_string,
        "%Y-%m-%d %H:%M"
    ).replace(tzinfo=timezone.utc)

    return calendar.timegm(dt.timetuple()) * 1_000_000


def format_timestamp(timestamp):

    return datetime.fromtimestamp(
        timestamp / 1_000_000,
        tz=timezone.utc
    ).strftime("%Y-%m-%d %H:%M UTC")


# ============================================================
# LOG RETURNS
# ============================================================

def calculate_log_return(previous_close, current_close):

    return math.log(current_close / previous_close)


# ============================================================
# EVENT ANALYSIS
# ============================================================

def analyze_event(candles, event_time):

    target = to_microseconds(event_time)

    index_by_time = {
        candle["open_time"]: i
        for i, candle in enumerate(candles)
    }

    if target not in index_by_time:

        print(f"EVENT NOT FOUND: {event_time}")
        return

    index = index_by_time[target]

    event = candles[index]

    print("\n" + "=" * 70)
    print(f"EVENT: {event_time} UTC")
    print("=" * 70)

    print("\nEVENT CANDLE")

    print(f"Open:       {event['open']}")
    print(f"High:       {event['high']}")
    print(f"Low:        {event['low']}")
    print(f"Close:      {event['close']}")
    print(f"Base volume: {event['volume']}")
    print(f"Quote volume: {event['quote_volume']}")
    print(f"Trades:      {event['trade_count']}")

    taker_ratio = (
        event["taker_buy_base"] / event["volume"]
        if event["volume"] > 0 else None
    )

    print(f"Taker buy ratio: {taker_ratio}")

    # Current return
    current_return = calculate_log_return(
        candles[index - 1]["close"],
        event["close"]
    )

    print(
        f"\nCurrent log return: "
        f"{current_return * 100:.8f}%"
    )

    # Previous rolling windows
    print("\nPREVIOUS ROLLING WINDOWS")

    for window in WINDOWS:

        if index < window + 1:
            continue

        historical_returns = [
            calculate_log_return(
                candles[j - 1]["close"],
                candles[j]["close"]
            )
            for j in range(index - window, index)
        ]

        mean_return = statistics.mean(historical_returns)
        std_return = statistics.stdev(historical_returns)

        if std_return > 0:

            zscore = (
                current_return - mean_return
            ) / std_return

        else:
            zscore = None

        historical_candles = candles[index-window:index]

        volumes = [
            c["volume"] for c in historical_candles
        ]

        trades = [
            c["trade_count"] for c in historical_candles
        ]

        print(f"\nWindow: {window} minutes")
        print(f"Mean return: {mean_return * 100:.10f}%")
        print(f"Std deviation: {std_return * 100:.10f}%")
        print(f"Recomputed Z-score: {zscore}")

        print(
            f"Historical median volume: "
            f"{statistics.median(volumes)}"
        )

        print(
            f"Historical median trades: "
            f"{statistics.median(trades)}"
        )

    # Nearby raw candles
    print("\nNEARBY RAW CANDLES")

    for j in range(max(1, index - 3),
                   min(len(candles), index + 4)):

        c = candles[j]

        ret = calculate_log_return(
            candles[j - 1]["close"],
            c["close"]
        )

        print(
            format_timestamp(c["open_time"]),
            f"O={c['open']}",
            f"H={c['high']}",
            f"L={c['low']}",
            f"C={c['close']}",
            f"VOL={c['volume']}",
            f"TRADES={c['trade_count']}",
            f"LOG_RETURN={ret * 100:.6f}%"
        )


# ============================================================
# MAIN
# ============================================================

def main():

    print("=" * 70)
    print("BINANCE EXTREME MARKET EVENT VERIFICATION")
    print("=" * 70)

    candles = load_candles(CSV_PATH)

    print(f"\nLoaded candles: {len(candles):,}")
    print(f"First candle: {format_timestamp(candles[0]['open_time'])}")
    print(f"Last candle: {format_timestamp(candles[-1]['open_time'])}")

    for event_time in EVENTS:

        analyze_event(candles, event_time)

    print("\n" + "=" * 70)
    print("RAW MARKET EVENT VERIFICATION COMPLETED")
    print("=" * 70)


if __name__ == "__main__":
    main()
