"""Export a local market snapshot or build a draft dashboard on local Superset."""
import argparse
import csv
import json
import math
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

SYMBOLS = ("BTCUSDT", "ETHUSDT")
CANDLE_MEASURES = (("close", "close_usdt"), ("base_volume", "base_volume"), ("open", "open_usdt"),
                   ("high", "high_usdt"), ("low", "low_usdt"), ("trade_count", "trade_count"))
SCORE_MEASURES = (("iforest_score", "iforest_score"), ("kmeans_distance_score", "kmeans_score"))
ALERT_HEADERS = ("event_utc", "symbol", "close", "sources", "severity", "iforest_score", "kmeans_score")
ORIGINS = {"historical_exchange", "historical_replay", "historical_holdout",
           "live_stream", "historical_bootstrap", "exchange_backfill"}
HEADERS = ("event_utc", "symbol", "data_origin", "measure", "value", "target_kind", "export_utc")
PANELS = (
    ("close_usdt", "Clôture en USDT", "echarts_timeseries_line", ",.2f"),
    ("base_volume", "Volume en unités de base", "echarts_timeseries_bar", ",.4f"),
    ("anomaly", "Anomalie observée (0/1)", "echarts_timeseries_bar", ".0f"),
    ("probability_5m", "Risque à +5 min · probabilité non calibrée", "echarts_timeseries_line", ".1%"),
)


def utc(value):
    instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if instant.utcoffset() != timedelta(0):
        raise ValueError(f"Expected a UTC timestamp, got {value!r}")
    return instant.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def observations(snapshot, allow_empty=False):
    """Keep missing measures absent and emit a prediction at its decision time."""
    generated = utc(snapshot["generated_at"])
    default_target = (snapshot.get("metrics") or {}).get("target_kind", "realized-p90")
    points = {}
    thresholds = snapshot.get("detector_thresholds") or {}
    decision = (snapshot.get("metrics") or {}).get("prediction_threshold_selected_on_validation")
    for table in ("candles", "scores", "alerts", "holdout", "forecasts", "issued", "outcomes"):
        for row in (snapshot.get(table) or {}).get("rows", []):
            symbol, origin = row["symbol"], row["data_origin"]
            if symbol not in SYMBOLS or origin not in ORIGINS:
                raise ValueError(f"Unexpected market or origin {symbol!r}, {origin!r}")
            when, target = row["open_time"], ""
            if table == "candles":
                values = {measure: row[field] for field, measure in CANDLE_MEASURES if row.get(field) is not None}
            elif table in ("scores", "alerts"):
                values = {"anomaly": 1 if table == "alerts" else row["anomaly_alert"]}
                if table == "scores":
                    values |= {measure: row[field] for field, measure in SCORE_MEASURES if row.get(field) is not None}
                    if origin == "live_stream":
                        values |= thresholds.get(symbol, {})
            elif table == "outcomes":
                when = row["outcome_due_at"]
                target = row["target_kind"]
                values = {"realized_rv_5m": row["future_rv_5m"], "observed_high_volatility": row["label"]}
            else:
                when = row["decision_time"]
                target = row.get("target_kind", default_target)
                if target not in ("realized-p90", "return-1pct"):
                    raise ValueError(f"Unknown risk target {target!r}")
                # "issued" is the durable ledger: it keeps forecasts whose deadline has passed.
                values = ({"probability_5m_issued": row["probability_high_volatility"]} if table == "issued" else
                          {"probability_5m": row["probability_high_volatility"],
                           "risk_5m": row["predict_high_volatility"]})
                if table == "issued" and decision is not None:
                    values["risk_threshold"] = decision
            for measure, value in values.items():
                key = (utc(when), symbol, origin, measure)
                if not math.isfinite(value) or value < 0 or (measure.startswith("probability_5m") and value > 1):
                    raise ValueError(f"Invalid {measure} for {key}")
                if measure in ("risk_5m", "anomaly") and value not in (0, 1):
                    raise ValueError(f"Invalid flag for {key}")
                # An alert table and the detector score describe a single event.
                if key in points and (measure != "anomaly" or points[key][0] != value):
                    raise ValueError(f"Duplicate or inconsistent point {key}")
                points[key] = (float(value), target)
    if not allow_empty and not (snapshot.get("candles") or {}).get("rows"):
        raise ValueError("No market candles to export")
    for key, (value, target) in sorted(points.items()):
        yield (*key, value, target, generated)


def export(snapshot, destination, allow_empty=False):
    if destination.suffix.lower() != ".csv":
        raise ValueError("Choose a CSV destination")
    rows = list(observations(json.loads(snapshot.read_text(encoding="utf-8")), allow_empty=allow_empty))
    destination.parent.mkdir(parents=True, exist_ok=True)
    pending = destination.with_suffix(".csv.tmp")
    with pending.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(HEADERS)
        writer.writerows(rows)
    pending.replace(destination)
    alerts(json.loads(snapshot.read_text(encoding="utf-8")), destination.with_name("alerts.csv"))
    return len(rows)


def alerts(snapshot, destination):
    """Live alerts only, with the detectors that raised them."""
    pending = destination.with_suffix(".csv.tmp")
    with pending.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(ALERT_HEADERS)
        for row in (snapshot.get("alerts") or {}).get("rows", []):
            if row["data_origin"] == "live_stream":
                writer.writerow([utc(row["open_time"]), row["symbol"], row["close"], row["alert_sources"],
                                 row["alert_severity"], row.get("iforest_score"), row.get("kmeans_distance_score")])
    pending.replace(destination)


def status(snapshot, destination, collection, folder):
    """Facts only. PostgreSQL derives ages and states when the panel is displayed."""
    def read(name):
        try:
            return json.loads((folder / name).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
    data = json.loads(snapshot.read_text(encoding="utf-8")) if snapshot.is_file() else {}
    context, producer = read("context-health.json"), read("producer-health.json")
    def latest(table, symbol, field):
        rows = [r for r in (data.get(table) or {}).get("rows", [])
                if r["symbol"] == symbol and r["data_origin"] == "live_stream"]
        return max(rows, key=lambda r: r[field], default={})
    pending = destination.with_suffix(".csv.tmp")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with pending.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        for symbol in SYMBOLS:
            forecast = latest("forecasts", symbol, "decision_time")
            writer.writerow([symbol, datetime.now(timezone.utc).isoformat(), collection,
                producer.get("websocket", "unknown"), context.get("state", "unknown"), data.get("generated_at"),
                latest("candles", symbol, "open_time").get("open_time"), latest("scores", symbol, "open_time").get("open_time"),
                forecast.get("decision_time"), forecast.get("recorded_at_utc"), forecast.get("outcome_due_at")])
    pending.replace(destination)


def chart(dataset, dashboard, symbol, measure, title, viz, fmt):
    metric = {"expressionType": "SIMPLE", "column": {"column_name": "value"},
              "aggregate": "MAX", "label": title, "hasCustomLabel": True}
    filters = [{"clause": "WHERE", "expressionType": "SIMPLE", "subject": col,
                "operator": "==", "comparator": val}
               for col, val in (("symbol", symbol), ("measure", measure))]
    params = {"datasource": f"{dataset}__table", "viz_type": viz,
              "x_axis": "event_utc", "granularity_sqla": "event_utc",
              "time_range": "No filter", "time_grain_sqla": "PT1M",
              "metrics": [metric], "groupby": ["data_origin"], "adhoc_filters": filters,
              "show_legend": True, "connectNulls": False, "y_axis_format": fmt,
              "row_limit": 50000, "zoomable": True, "stack": False}
    return {"slice_name": f"{symbol} · {title}", "viz_type": viz,
            "datasource_id": dataset, "datasource_type": "table",
            "dashboards": [dashboard], "params": json.dumps(params)}


def create_dashboard(request, dataset):
    columns = request("GET", f"dataset/{dataset}")["result"]["columns"]
    if not set(HEADERS).issubset(col["column_name"] for col in columns):
        raise ValueError("The Superset dataset does not match the market CSV")
    if not any(c["column_name"] == "event_utc" and c["is_dttm"] for c in columns):
        raise ValueError("Mark event_utc as a temporal column in the dataset")
    dashboard = request("POST", "dashboard/", dashboard_title="Binance · Marchés et risques (UTC)",
                        published=False)["id"]
    root, grid = "ROOT_ID", "GRID_ID"
    layout = {"DASHBOARD_VERSION_KEY": "v2",
              root: {"id": root, "type": "ROOT", "children": [grid]},
              grid: {"id": grid, "type": "GRID", "parents": [root], "children": []}}
    for panel in PANELS:
        row = f"ROW-{panel[0]}"
        layout[grid]["children"].append(row)
        layout[row] = {"id": row, "type": "ROW", "parents": [root, grid], "children": [],
                       "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for symbol in SYMBOLS:
            body = chart(dataset, dashboard, symbol, *panel)
            chart_id = request("POST", "chart/", **body)["id"]
            key = f"CHART-{chart_id}"
            layout[row]["children"].append(key)
            layout[key] = {"id": key, "type": "CHART", "parents": [root, grid, row], "children": [],
                           "meta": {"chartId": chart_id, "sliceName": body["slice_name"],
                                    "width": 6, "height": 45}}
    request("PUT", f"dashboard/{dashboard}", position_json=json.dumps(layout))
    return dashboard


def provision(port, dataset):
    import requests
    url = f"http://127.0.0.1:{port}"
    with requests.Session() as session:
        session.trust_env = False
        session.headers.update(Authorization="Bearer " + os.environ["SUPERSET_ACCESS_TOKEN"])

        def request(method, path, **data):
            response = session.request(method, f"{url}/api/v1/{path}", json=data or None,
                                       allow_redirects=False, timeout=30)
            response.raise_for_status()
            return response.json()

        session.headers["X-CSRFToken"] = request("GET", "security/csrf_token/")["result"]
        dashboard = create_dashboard(request, dataset)
        print(f"{url}/superset/dashboard/{dashboard}/")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    cmd = parser.add_subparsers(dest="command", required=True)
    write = cmd.add_parser("export")
    write.add_argument("snapshot", type=Path)
    write.add_argument("destination", type=Path)
    write.add_argument("--allow-empty", action="store_true")
    state = cmd.add_parser("status")
    state.add_argument("snapshot", type=Path)
    state.add_argument("destination", type=Path)
    state.add_argument("--collection", choices=("running", "stopped", "interrupted", "failed"), required=True)
    create = cmd.add_parser("create")
    create.add_argument("--dataset", type=int, required=True)
    create.add_argument("--port", type=int, default=8088)
    args = parser.parse_args()
    if args.command == "export":
        print("SUPERSET_MEASURES_EXPORTED", export(args.snapshot, args.destination, allow_empty=args.allow_empty))
    elif args.command == "status":
        status(args.snapshot, args.destination, args.collection, Path(__file__).resolve().parents[1])
        print("SUPERSET_STATUS_EXPORTED", args.collection)
    else:
        provision(args.port, args.dataset)
