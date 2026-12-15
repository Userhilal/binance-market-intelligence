"""Render an offline review of the actual dashboard snapshot (no backend needed)."""
import argparse
import html
import json
from pathlib import Path
import plotly.graph_objects as go
from plotly.subplots import make_subplots

p=argparse.ArgumentParser(description=__doc__)
p.add_argument("snapshot",type=Path)
p.add_argument("output",type=Path)
args=p.parse_args()
snapshot=json.loads(args.snapshot.read_text(encoding="utf-8"))
pieces=[]
def add(figure):
    figure.update_layout(template="plotly_white",margin=dict(l=42,r=22,t=60,b=25))
    pieces.append(figure.to_html(full_html=False,include_plotlyjs=True if not pieces else False))
for symbol in ("BTCUSDT","ETHUSDT"):
    candles=[r for r in snapshot["candles"]["rows"] if r["symbol"]==symbol and r["data_origin"]=="historical_replay"]
    if candles:
        fig=make_subplots(rows=2,cols=1,shared_xaxes=True,row_heights=[.7,.3],vertical_spacing=.08)
        times=[r["open_time"] for r in candles]
        fig.add_trace(go.Candlestick(x=times,**{k:[r[k] for r in candles] for k in ["open","high","low","close"]},name=symbol),row=1,col=1)
        fig.add_trace(go.Bar(x=times,y=[r["base_volume"] for r in candles],name="Volume",marker_color="#D49A00"),row=2,col=1)
        fig.update_layout(title=f"{symbol} · Rejeu historique (UTC)",xaxis_rangeslider_visible=False,height=480)
        fig.update_yaxes(title="USDT",row=1,col=1)
        add(fig)
if (holdout:=snapshot.get("holdout")) is not None:
    fig=go.Figure()
    for s in ("BTCUSDT","ETHUSDT"):
        values=[r for r in holdout["rows"] if r["symbol"]==s]
        if not values:
            continue
        fig.add_trace(go.Scatter(x=[r["decision_time"] for r in values],y=[r["probability_high_volatility"] for r in values],
            name=s,mode="lines",customdata=[r["label"] for r in values],
            hovertemplate="%{x}<br>Probabilité : %{y:.2%}<br>Volatilité haute observée : %{customdata}<extra></extra>"))
    fig.update_layout(title="Prévision à +5 min · période historique de test",yaxis=dict(tickformat=".0%"),height=400)
    add(fig)
alert_rows=(snapshot.get("alerts") or {}).get("rows",[])
alert_html="".join("<tr>"+"".join(f"<td>{html.escape(str(r.get(k,'')))}</td>" for k in
                    ("open_time","symbol","alert_severity","alert_sources"))+"</tr>" for r in alert_rows)
metric=""
if snapshot.get("metrics"):
    m=snapshot["metrics"]; model=m["test_random_forest"]; baseline=m["test_recent_volatility_baseline"]
    metric=f"<p>Test hors échantillon : {model['rows']:,} fenêtres. PR-AUC Random Forest : {model['pr_auc']:.3f} ; référence : {baseline['pr_auc']:.3f}.</p>"
args.output.parent.mkdir(parents=True,exist_ok=True)
args.output.write_text(f"""<!doctype html><html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Binance · Résultats vérifiés</title><style>body{{margin:2rem auto;max-width:1100px;padding:0 1.25rem;font:16px/1.5 system-ui;color:#182335}}
h1{{margin-bottom:.25rem}}small{{color:#485569}}td,th{{text-align:left;padding:.45rem 1rem;border-bottom:1px solid #eee}}
section{{margin:1.5rem 0}}.tag{{border-left:4px solid #D49A00;padding:.7rem;background:#fff9e7}}</style></head><body>
<h1>Binance · Résultats vérifiés</h1><small>Instantané : {html.escape(snapshot['generated_at'])}</small>
<p class="tag">Données Binance réelles. Les bougies et les alertes présentées sont des rejeux historiques, pas des observations en direct. Les probabilités viennent d’un test sur une période passée tenue à l’écart de l’entraînement.</p>
{metric}<section>{''.join(pieces)}</section><h2>Alertes effectivement publiées lors du rejeu</h2>
{"<table><tr><th>UTC</th><th>Marché</th><th>Sévérité</th><th>Détecteurs</th></tr>"+alert_html+"</table>" if alert_rows else "<p>Aucune alerte disponible dans cet instantané.</p>"}
<p>Les alertes décrivent une anomalie observée. Elles ne sont pas des prévisions de volatilité.</p></body></html>""",encoding="utf-8")
print("BINANCE_OFFLINE_REPORT_WRITTEN",args.output)
