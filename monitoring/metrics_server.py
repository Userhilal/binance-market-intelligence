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


def load_optional(path):
    """Side reports are optional: a missing or half-written file hides only its own metrics."""
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def line(name, value, **labels):
    if value is None or not math.isfinite(float(value)):
        return []
    text = ",".join(f'{k}="{v}"' for k, v in labels.items())
    return [f"binance_{name}{{{text}}} {float(value)}" if text else f"binance_{name} {float(value)}"]


def stream_metrics(health, now):
    """Throughput, batch time, lag and state of the three Structured Streaming jobs."""
    if not health:
        return []
    lines = line("stream_running", health["state"] == "running")
    lines += line("stream_status_age_seconds", max(0.0, now - timestamp(health["timestamp"])))
    if health.get("started_at"):
        lines += line("stream_started_timestamp_seconds", timestamp(health["started_at"]))
    for query, status in health["queries"].items():
        job = query.replace("binance_phase6_", "")
        lines += line("stream_job_active", status["active"], query=job)
        for key, metric in (("rows_per_second", "stream_input_rows_per_second"),
                            ("processed_rows_per_second", "stream_processed_rows_per_second"),
                            ("late_rows", "stream_late_rows"), ("kafka_messages_behind", "stream_kafka_messages_behind")):
            lines += line(metric, status.get(key), query=job)
        if status.get("batch_ms") is not None:
            lines += line("stream_batch_seconds", status["batch_ms"] / 1000, query=job)
    return lines


def model_metrics(report, now):
    """Drift, alert rates and realized performance written by monitoring/model_monitor.py."""
    if not report:
        return []
    lines = line("model_report_age_seconds", max(0.0, now - timestamp(report["generated_at"])))
    for kind, count in report["quarantine"].items():
        lines += line("quarantined_records", count, kind=kind)
    for symbol, entry in report["symbols"].items():
        for name, value in entry["psi"].items():
            lines += line("model_psi", value, symbol=symbol, variable=name)
        for name, value in entry["alert_rate"].items():
            lines += line("model_alert_rate", value, symbol=symbol, detector=name)
        for name, value in entry["rows"].items():
            lines += line("model_observations", value, symbol=symbol, source=name)
        lines += line("model_risk_predicted_rate", entry.get("risk_predicted_rate"), symbol=symbol)
        realized = entry["risk_performance"] or {}
        enough = realized.get("rows", 0) >= report.get("minimum_rows", 100)
        for name, value in realized.items():
            if not enough and name not in {"rows", "positives", "tp", "fp", "fn", "tn"}:
                continue  # a rate over a handful of forecasts would mislead
            lines += line("model_risk_performance", value, symbol=symbol, measure=name)
    return lines


def text_metrics(path=PATH, now=None):
    now = now or datetime.now(timezone.utc)
    side = (stream_metrics(load_optional(path.with_name("stream-health.json")), now.timestamp())
            + model_metrics(load_optional(path.with_name("model-monitoring.json")), now.timestamp()))
    if not path.is_file():
        return "\n".join(["binance_snapshot_available 0", *side]) + "\n"
    data = json.loads(path.read_text(encoding="utf-8"))
    now = now.timestamp()
    age = max(0.0, now - timestamp(data["generated_at"]))
    lines = ["binance_snapshot_available 1", f"binance_snapshot_age_seconds {age}", *side]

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
            for key, metric in (("iforest_score", "iforest_score"), ("kmeans_distance_score", "kmeans_score")):
                if score.get(key) is not None:
                    gauge("live_" + metric, symbol, score[key])
            if score.get("scored_at_utc"):
                gauge("live_scoring_latency_seconds", symbol, timestamp(score["scored_at_utc"]) - closed)

        forecast = latest_live("forecasts", symbol, "decision_time")
        if forecast is not None:
            decision = timestamp(forecast["decision_time"])
            # target_end_time is the open of the last target candle. The horizon ends when
            # that candle closes (outcome_due_at); older snapshots stored the close directly.
            target = timestamp(forecast.get("outcome_due_at") or forecast["target_end_time"])
            if target - decision != 300 or decision > now:
                raise ValueError("Invalid live forecast horizon or decision time.")
            gauge("live_forecast_probability", symbol, forecast["probability_high_volatility"])
            gauge("live_forecast_flag", symbol, forecast["predict_high_volatility"])
            gauge("live_forecast_age_seconds", symbol, max(0, now - decision))
            gauge("live_forecast_decision_timestamp_seconds", symbol, decision)
            gauge("live_forecast_target_timestamp_seconds", symbol, target)
            if forecast.get("predicted_at_utc"):
                gauge("live_forecast_latency_seconds", symbol, timestamp(forecast["predicted_at_utc"]) - decision)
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
