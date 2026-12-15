"""Local Prometheus-format dashboard health exporter; missing values are omitted."""
import json
import math
import os
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

PATH = Path(os.getenv("BINANCE_SNAPSHOT_PATH", "/data/snapshot.json"))


SYMBOLS = ("BTCUSDT", "ETHUSDT")


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def text_metrics(path=PATH, now=None):
    if not path.is_file():
        return "binance_snapshot_available 0\n"
    data = json.loads(path.read_text(encoding="utf-8"))
    now = (now or datetime.now(timezone.utc)).timestamp()
    age = max(0.0, now - timestamp(data["generated_at"]))
    lines = ["binance_snapshot_available 1", f"binance_snapshot_age_seconds {age}"]

    def gauge(name, symbol, value):
        number = float(value)
        if math.isfinite(number):
            lines.append(f'binance_{name}{{symbol="{symbol}"}} {number}')

    for key in ("candles", "scores", "alerts", "holdout", "forecasts"):
        if (table := data.get(key)) is not None:
            lines.append(f'binance_snapshot_delta_version{{table="{key}"}} {table["delta_version"]}')
            lines.append(f'binance_snapshot_rows{{table="{key}"}} {len(table["rows"])}')

    def latest_live(table, symbol, event_time):
        rows = [r for r in (data.get(table) or {}).get("rows", [])
                if r["symbol"] == symbol and r["data_origin"] == "live_stream"]
        return max(rows, key=lambda row: timestamp(row[event_time]), default=None)

    for symbol in SYMBOLS:
        candle = latest_live("candles", symbol, "open_time")
        if candle is not None:
            closed = timestamp(candle["open_time"]) + 60
            gauge("live_candle_age_seconds", symbol, max(0, now - closed))
            gauge("live_candle_closed_timestamp_seconds", symbol, closed)
            for key, metric in (("close", "close_usdt"), ("base_volume", "base_volume"),
                                ("trade_count", "trade_count")):
                if candle.get(key) is not None:
                    gauge("live_" + metric, symbol, candle[key])

        score = latest_live("scores", symbol, "open_time")
        if score is not None:
            gauge("live_anomaly_flag", symbol, score["anomaly_alert"])
            closed = timestamp(score["open_time"]) + 60
            gauge("live_anomaly_age_seconds", symbol, max(0, now - closed))

        forecast = latest_live("forecasts", symbol, "decision_time")
        if forecast is not None:
            decision = timestamp(forecast["decision_time"])
            # target_end_time is the open time of the fifth target candle.
            # outcome_due_at is one minute later, when that candle is closed
            # and the full five-minute outcome is actually observable.
            target = timestamp(forecast.get("outcome_due_at") or forecast["target_end_time"])
            if target - decision != 300 or decision > now:
                raise ValueError("Invalid live forecast horizon or decision time.")
            gauge("live_forecast_probability", symbol, forecast["probability_high_volatility"])
            gauge("live_forecast_flag", symbol, forecast["predict_high_volatility"])
            gauge("live_forecast_age_seconds", symbol, max(0, now - decision))
            gauge("live_forecast_decision_timestamp_seconds", symbol, decision)
            gauge("live_forecast_target_timestamp_seconds", symbol, target)
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path!="/metrics":
            self.send_error(404)
            return
        try:
            data=text_metrics().encode()
        except (OSError, ValueError, KeyError, TypeError):
            self.send_error(503,"Snapshot unavailable")
            return
        self.send_response(200)
        self.send_header("Content-Type","text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length",str(len(data)))
        self.end_headers()
        self.wfile.write(data)


if __name__=="__main__":
    ThreadingHTTPServer((os.getenv("METRICS_HOST","127.0.0.1"), int(os.getenv("METRICS_PORT","9188"))),Handler).serve_forever()
