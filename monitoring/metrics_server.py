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


def resource_metrics(report, now):
    """CPU, memory and disk sampled every minute by delivery/manage.py."""
    if not report:
        return []
    age = max(0.0, now - timestamp(report["timestamp"]))
    lines = line("resources_age_seconds", age)
    if age > 180:
        return lines  # an old sample says nothing about the present load
    lines += line("disk_free_bytes", report.get("free_disk_bytes"))
    for name, use in report["containers"].items():
        lines += line("container_cpu_percent", use["cpu_percent"], service=name)
        lines += line("container_memory_mib", use["memory_mib"], service=name)
        lines += line("container_memory_ratio", use["memory_mib"] / use["memory_limit_mib"], service=name)
    return lines


def stream_metrics(path, now):
    if not path.is_file():
        return []
    health = json.loads(path.read_text(encoding="utf-8"))
    queries = health.get("queries", {})
    if not isinstance(queries, dict):
        raise ValueError("Invalid stream health query map")
    lines = [f"binance_stream_health_age_seconds {max(0.0, now-timestamp(health['timestamp']))}"]
    for name, status in queries.items():
        if not isinstance(status, dict):
            raise ValueError("Invalid stream query health")
        label = json.dumps(str(name))
        active = health.get("state") == "running" and status.get("active") is True
        lines.append(f'binance_stream_active{{query={label}}} {float(active)}')
        for field, metric in (("rows_per_second", "input_rows_per_second"),
                              ("processed_rows_per_second", "processed_rows_per_second"),
                              ("batch_ms", "batch_duration_ms"), ("late_rows", "late_rows"),
                              ("kafka_messages_behind", "kafka_messages_behind")):
            value = status.get(field)
            if value is not None and math.isfinite(float(value)):
                lines.append(f'binance_stream_{metric}{{query={label}}} {float(value)}')
        if status.get("watermark") and not status["watermark"].startswith("1970"):
            lines.append(f'binance_stream_watermark_delay_seconds{{query={label}}} '
                         f'{max(0.0, now-timestamp(status["watermark"]))}')
    return lines


def text_metrics(path=PATH, now=None):
    now = (now or datetime.now(timezone.utc)).timestamp()
    health_lines = stream_metrics(path.with_name("stream-health.json"), now)
    producer_file = path.with_name("producer-health.json")
    if producer_file.is_file():
        producer = json.loads(producer_file.read_text(encoding="utf-8"))
        producer_age = max(0.0, now-timestamp(producer["timestamp"]))
        health_lines.extend([
            f"binance_producer_heartbeat_age_seconds {producer_age}",
            f"binance_producer_running {int(producer.get('state') == 'running' and producer_age <= 15)}",
            f"binance_producer_explicitly_stopped {int(producer.get('state') == 'stopped')}",
        ])
        for key in ("enqueued", "delivered", "failed", "retried"):
            value = producer.get("counters", {}).get(key)
            if value is not None:
                health_lines.append(f'binance_producer_messages{{status="{key}"}} {int(value)}')
        if producer.get("websocket"):
            health_lines.extend(line("producer_recovered_trades", producer.get("recovered_trades")))
            health_lines.extend(line("producer_reconnections", producer.get("reconnections")))
            if producer.get("last_trade_utc"):
                health_lines.extend(line("last_trade_age_seconds", max(0.0, now-timestamp(producer["last_trade_utc"]))))
            health_lines.append(f"binance_websocket_connected {int(producer['websocket'] == 'connected' and producer_age <= 15)}")
    context_file = path.with_name("context-health.json")
    if context_file.is_file():
        context = json.loads(context_file.read_text(encoding="utf-8"))
        health_lines.extend([f"binance_context_degraded {int(context.get('state') != 'current')}",
                             f"binance_context_consecutive_failures {int(context['consecutive_failures'])}"])
        if context.get("last_success_utc"):
            health_lines.append(f"binance_context_age_seconds {max(0.0, now-timestamp(context['last_success_utc']))}")
    health_lines.extend(model_metrics(load_optional(path.with_name("model-monitoring.json")), now))
    health_lines.extend(resource_metrics(load_optional(path.with_name("resources.json")), now))
    if not path.is_file():
        return "\n".join(["binance_snapshot_available 0", *health_lines]) + "\n"
    data = json.loads(path.read_text(encoding="utf-8"))
    age = max(0.0, now - timestamp(data["generated_at"]))
    lines = ["binance_snapshot_available 1", f"binance_snapshot_age_seconds {age}",
             f"binance_snapshot_generated_timestamp_seconds {timestamp(data['generated_at'])}", *health_lines]

    def gauge(name, symbol, value):
        number = float(value)
        if math.isfinite(number):
            lines.append(f'binance_{name}{{symbol="{symbol}"}} {number}')

    for key in ("candles", "scores", "alerts", "holdout", "forecasts", "outcomes"):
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
            gauge("live_forecast_remaining_seconds", symbol, max(0, target-now))
            if forecast.get("issued_at_utc") is not None:
                issued = timestamp(forecast["issued_at_utc"])
                if not decision <= issued <= now:
                    raise ValueError("Invalid inference completion clock")
                gauge("live_forecast_inference_delay_seconds", symbol, issued-decision)

        outcome = latest_live("outcomes", symbol, "outcome_observed_at")
        if outcome is not None:
            observed = timestamp(outcome["outcome_observed_at"])
            due = timestamp(outcome["outcome_due_at"])
            if not due <= observed <= now or outcome.get("label") not in (0, 1):
                raise ValueError("Invalid or future observed outcome")
            if outcome.get("future_rv_5m") is not None:
                gauge("live_outcome_rv_5m", symbol, outcome["future_rv_5m"])
            gauge("live_outcome_label", symbol, outcome["label"])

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
