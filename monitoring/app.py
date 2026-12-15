"""Read-only Binance monitoring dashboard. No generated or substitute data."""
import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st
import plotly.graph_objects as go

st.set_page_config(page_title="Binance · Surveillance du marché",page_icon="📊",layout="wide")
ORIGINS={"historical_exchange":"Historique Binance","historical_replay":"Rejeu de transactions Binance",
         "historical_holdout":"Test hors échantillon","live_stream":"Flux direct","historical_bootstrap":"Contexte historique"}
PATH=Path(os.getenv("BINANCE_SNAPSHOT_PATH","monitoring/snapshot.json"))
CANDLE_COLOR="#D49A00"


def frame(snapshot,key,symbol,origin=None):
    rows=(snapshot.get(key) or {}).get("rows",[])
    rows=[r for r in rows if r["symbol"]==symbol and (origin is None or r["data_origin"]==origin)]
    result=pd.DataFrame(rows)
    if len(result):
        for col in ("open_time","decision_time","target_end_time","outcome_observed_at"):
            if col in result:
                result[col]=pd.to_datetime(result[col],utc=True)
        result=result.sort_values("open_time")
    return result


@st.fragment(run_every="30s")
def show():
    st.title("Binance · Surveillance du marché")
    st.caption("BTCUSDT / ETHUSDT · Horodatages UTC · Sources réelles uniquement")
    if not PATH.is_file():
        st.warning("Aucun instantané réel n’est disponible. Exécutez l’export depuis les tables Delta.")
        return
    with PATH.open(encoding="utf-8") as file:
        snapshot=json.load(file)
    st.caption(f"Instantané produit le {snapshot['generated_at']}. Le mode direct indique la provenance, pas la fraîcheur.")
    choice,provenance=st.columns([1,2])
    symbol=choice.selectbox("Marché",["BTCUSDT","ETHUSDT"])
    available=list(dict.fromkeys(r["data_origin"] for r in snapshot["candles"]["rows"] if r["symbol"]==symbol))
    if not available:
        st.info("Aucune bougie réelle disponible pour ce marché.")
        return
    origin=provenance.selectbox("Source des bougies",available,format_func=lambda item:ORIGINS.get(item,item))
    market,anomalies,volatility,quality=st.tabs(["Marché","Anomalies","Volatilité à +5 min","Qualité"])
    candles=frame(snapshot,"candles",symbol,origin)
    with market:
        last=candles.iloc[-1]
        a,b,c=st.columns(3)
        a.metric("Dernière clôture affichée",f"{last['close']:,.2f} USDT")
        b.metric("Volume de la dernière minute",f"{last['base_volume']:,.4f}")
        c.metric("Transactions de la dernière minute",f"{last['trade_count']:,}")
        st.caption(f"Dernière bougie : {last['open_time']}. Source : {ORIGINS.get(origin,origin)}.")
        if origin=="live_stream":
            age=(pd.Timestamp.now(tz="UTC")-(last["open_time"]+pd.Timedelta(minutes=1))).total_seconds()
            if age>300:
                st.warning(f"Dernière bougie directe vieille de {int(age//60)} minutes.")
        fig=go.Figure(go.Candlestick(x=candles["open_time"],open=candles["open"],high=candles["high"],
                                    low=candles["low"],close=candles["close"],name=symbol,
                                    increasing_line_color="#16825D",decreasing_line_color="#B83550"))
        fig.update_layout(xaxis_rangeslider_visible=False,margin=dict(l=20,r=20,t=15,b=20),yaxis_title="USDT")
        st.plotly_chart(fig,width="stretch")
        st.bar_chart(candles,x="open_time",y="base_volume",color=CANDLE_COLOR)
    with anomalies:
        alerts=frame(snapshot,"alerts",symbol,origin)
        scores=frame(snapshot,"scores",symbol,origin)
        st.caption("Alertes d’anomalie observée : distinctes de la prévision de volatilité.")
        if len(scores):
            st.line_chart(scores,x="open_time",y=["iforest_score","kmeans_distance_score"])
        else:
            st.info("Aucun score d’anomalie disponible pour cette source.")
        if len(alerts):
            st.dataframe(alerts[[c for c in ["open_time","alert_severity","alert_sources","alert_id"] if c in alerts]],
                         width="stretch",hide_index=True)
        else:
            st.info("Aucune alerte publiée disponible pour cette source et cet instantané.")
    with volatility:
        vals=frame(snapshot,"holdout",symbol)
        future=frame(snapshot,"forecasts",symbol,origin)
        stats=snapshot.get("metrics")
        st.caption("La probabilité du modèle porte sur les cinq minutes suivantes. Elle n’est pas calibrée.")
        if stats:
            model=stats["test_random_forest"]
            baseline=stats["test_recent_volatility_baseline"]
            a,b,c=st.columns(3)
            a.metric("PR-AUC · Random Forest",f"{model['pr_auc']:.3f}")
            b.metric("PR-AUC · Référence",f"{baseline['pr_auc']:.3f}")
            c.metric("Observations de test",f"{model['rows']:,}")
        if len(future):
            st.subheader(ORIGINS.get(origin,origin))
            st.line_chart(future,x="decision_time",y="probability_high_volatility")
            st.caption("Aucun résultat futur n’est imputé.")
        else:
            st.info("Pas de prévisions opérationnelles disponibles pour cette source.")
        if len(vals):
            st.subheader("Évaluation historique hors échantillon")
            st.line_chart(vals,x="decision_time",y="probability_high_volatility")
            st.dataframe(vals[["decision_time","outcome_observed_at","probability_high_volatility","future_rv_5m","label"]].tail(30),
                         width="stretch",hide_index=True)
    with quality:
        st.subheader("Traçabilité du dernier export")
        if snapshot.get("convergence"):
            audit=snapshot["convergence"]
            st.dataframe(pd.DataFrame(audit["sources"]),width="stretch",hide_index=True)
            st.write("Minutes manquantes conservées à la jointure batch/temps réel :",audit["missing_minutes_preserved"])
        versions={k:v["delta_version"] for k in ["candles","scores","alerts","holdout","forecasts"]
                  if (v:=snapshot.get(k)) is not None}
        st.write("Versions Delta lues :",versions)
        st.caption("Les minutes manquantes ne sont pas reconstituées avec de fausses données.")


show()
