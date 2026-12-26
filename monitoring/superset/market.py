"""Export a local market snapshot or build a draft dashboard on local Superset."""
import argparse
import csv
import json
import math
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

SYMBOLS = ("BTCUSDT", "ETHUSDT")
ORIGINS = {"historical_exchange", "historical_replay", "historical_holdout",
           "live_stream", "historical_bootstrap", "exchange_backfill"}
HEADERS = ("event_utc", "symbol", "data_origin", "measure", "value", "target_kind", "export_utc")
LIVE_WINDOW = 'DATEADD(DATETIME("now"), -12, hour) : now'
PANELS = (
    ("close_usdt", "Clôture en USDT", "echarts_timeseries_line", ",.2f"),
    ("base_volume", "Volume en unités de base", "echarts_timeseries_bar", ",.4f"),
    ("anomaly", "Anomalie observée (0/1)", "echarts_timeseries_bar", ".0f"),
    ("probability_5m", "Risque de mouvement ≥ 1 % à +5 min · score non calibré", "echarts_timeseries_line", ".1%"),
    ("risk_5m", "Forte volatilité prévue à +5 min (0/1)", "echarts_timeseries_bar", ".0f"),
)
RENAMED = {"Risque à +5 min · probabilité non calibrée": PANELS[3][1]}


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
    for table in ("candles", "scores", "alerts", "holdout", "forecasts", "outcomes"):
        for row in (snapshot.get(table) or {}).get("rows", []):
            symbol, origin = row["symbol"], row["data_origin"]
            if symbol not in SYMBOLS or origin not in ORIGINS:
                raise ValueError(f"Unexpected market or origin {symbol!r}, {origin!r}")
            when, target = row["open_time"], ""
            if table == "candles":
                values = {"close_usdt": row["close"], "base_volume": row["base_volume"]}
            elif table in ("scores", "alerts"):
                values = {"anomaly": 1 if table == "alerts" else row["anomaly_alert"]}
            elif table == "outcomes":
                when = row["outcome_due_at"]
                target = row["target_kind"]
                values = {"realized_rv_5m": row["future_rv_5m"], "observed_high_volatility": row["label"]}
            else:
                when = row["decision_time"]
                target = row.get("target_kind", default_target)
                if target not in ("realized-p90", "return-1pct"):
                    raise ValueError(f"Unknown risk target {target!r}")
                values = {"probability_5m": row["probability_high_volatility"],
                          "risk_5m": row["predict_high_volatility"]}
            for measure, value in values.items():
                key = (utc(when), symbol, origin, measure)
                if not math.isfinite(value) or value < 0 or (measure == "probability_5m" and value > 1):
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
    return len(rows)


def chart(dataset, dashboard, symbol, measure, title, viz, fmt, time_range="No filter"):
    metric = {"expressionType": "SIMPLE", "column": {"column_name": "value"},
              "aggregate": "MAX", "label": title, "hasCustomLabel": True}
    filters = [{"clause": "WHERE", "expressionType": "SIMPLE", "subject": col,
                "operator": "==", "comparator": val}
               for col, val in (("symbol", symbol), ("measure", measure))]
    params = {"datasource": f"{dataset}__table", "viz_type": viz,
              "x_axis": "event_utc", "granularity_sqla": "event_utc",
              "time_range": time_range, "time_grain_sqla": "PT1M",
              "metrics": [metric], "groupby": ["data_origin"], "adhoc_filters": filters,
              "show_legend": True, "connectNulls": False, "y_axis_format": fmt,
              "row_limit": 50000, "zoomable": True, "stack": False}
    if measure == "close_usdt":
        params["truncateYAxis"] = True  # an axis from zero would flatten every price move
    elif fmt == ".0f":
        params["y_axis_bounds"] = [0, 1]
    return {"slice_name": f"{symbol} · {title}", "viz_type": viz,
            "datasource_id": dataset, "datasource_type": "table",
            "dashboards": [dashboard], "params": json.dumps(params)}


def create_dashboard(request, dataset, time_range="No filter", published=False, dashboard=None, charts=None):
    """Create the dashboard, or bring an existing one up to date; charts maps known names to IDs."""
    columns = request("GET", f"dataset/{dataset}")["result"]["columns"]
    if not set(HEADERS).issubset(col["column_name"] for col in columns):
        raise ValueError("The Superset dataset does not match the market CSV")
    if not any(c["column_name"] == "event_utc" and c["is_dttm"] for c in columns):
        raise ValueError("Mark event_utc as a temporal column in the dataset")
    if dashboard is None:
        dashboard = request("POST", "dashboard/", dashboard_title="Binance · Marchés et risques (UTC)",
                            published=published)["id"]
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
            body = chart(dataset, dashboard, symbol, *panel, time_range)
            chart_id = (charts or {}).get(body["slice_name"])
            if chart_id:
                request("PUT", f"chart/{chart_id}", **body)
            else:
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


def setup(port, time_range):
    """Connect the read-only account, then create the dataset and dashboard once."""
    from urllib.parse import quote_plus

    import requests
    url = f"http://127.0.0.1:{port}"
    title = "Binance · Marchés et risques (UTC)"
    with requests.Session() as session:
        session.trust_env = False

        def request(method, path, **data):
            response = session.request(method, f"{url}/api/v1/{path}", json=data or None,
                                       allow_redirects=False, timeout=60)
            if not response.ok:
                # The body can echo the connection string, so report only the status.
                raise RuntimeError(f"{method} {path} failed with HTTP {response.status_code}")
            return response.json()

        def existing(kind, field, name):
            rows = request("GET", f"{kind}/?q=(page_size:100)")["result"]
            return next((row["id"] for row in rows if row[field] == name), None)

        token = request("POST", "security/login", username="admin", provider="db", refresh=False,
                        password=os.environ["SUPERSET_ADMIN_PASSWORD"])["access_token"]
        session.headers["Authorization"] = "Bearer " + token
        session.headers["X-CSRFToken"] = request("GET", "security/csrf_token/")["result"]
        session.headers["Referer"] = url
        database = existing("database", "database_name", "Binance live") or request(
            "POST", "database/", database_name="Binance live", expose_in_sqllab=True,
            sqlalchemy_uri="postgresql+psycopg2://market_reader:"
            + quote_plus(os.environ["MARKET_READER_PASSWORD"]) + "@market-db:5432/binance")["id"]
        dataset = existing("dataset", "table_name", "observations") or request(
            "POST", "dataset/", database=database, schema="market", table_name="observations")["id"]
        dashboard = existing("dashboard", "dashboard_title", title)
        charts = {row["slice_name"]: row["id"]
                  for row in request("GET", "chart/?q=(page_size:100)")["result"]}
        for old, new in RENAMED.items():
            for symbol in SYMBOLS:
                if f"{symbol} · {old}" in charts:
                    charts.setdefault(f"{symbol} · {new}", charts[f"{symbol} · {old}"])
        # Safe to repeat: known charts are updated in place and only missing ones are added.
        dashboard = create_dashboard(request, dataset, time_range, True, dashboard, charts)
        request("PUT", f"dashboard/{dashboard}", json_metadata=json.dumps({"refresh_frequency": 60}))
        print(f"{url}/superset/dashboard/{dashboard}/")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    cmd = parser.add_subparsers(dest="command", required=True)
    write = cmd.add_parser("export")
    write.add_argument("snapshot", type=Path)
    write.add_argument("destination", type=Path)
    write.add_argument("--allow-empty", action="store_true")
    create = cmd.add_parser("create")
    create.add_argument("--dataset", type=int, required=True)
    create.add_argument("--port", type=int, default=8088)
    ready = cmd.add_parser("setup")
    ready.add_argument("--port", type=int, default=8088)
    # Superset's own "Last day" means yesterday, so use a rolling window.
    ready.add_argument("--time-range", default=LIVE_WINDOW)
    args = parser.parse_args()
    if args.command == "export":
        print("SUPERSET_MEASURES_EXPORTED", export(args.snapshot, args.destination, allow_empty=args.allow_empty))
    elif args.command == "setup":
        setup(args.port, args.time_range)
    else:
        provision(args.port, args.dataset)
