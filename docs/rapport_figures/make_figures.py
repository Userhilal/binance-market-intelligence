"""Figures of the technical report, built only from versioned evidence (read-only).

Usage: python docs/rapport_figures/make_figures.py  (from the repository root, matplotlib required)
Each figure names its source file in its caption in docs/RAPPORT_TECHNIQUE.md.
"""
import json
import re
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(__file__).resolve().parent
VW = ROOT / "docs" / "validation_windows"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False, "axes.spines.right": False})
BLUE, ORANGE, GREY, GREEN, RED = "#2b6cb0", "#dd6b20", "#a0aec0", "#2f855a", "#c53030"


def load(rel):
    return json.loads((VW / rel).read_text(encoding="utf-8"))


def save(fig, name):
    fig.savefig(OUT / name, dpi=160, bbox_inches="tight")
    plt.close(fig)
    print("written", name)


def architecture():
    fig, ax = plt.subplots(figsize=(10, 5.6))
    ax.set_xlim(0, 100); ax.set_ylim(0, 60); ax.axis("off")

    def box(x, y, w, h, text, color):
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.6", fc=color, ec="#2d3748", lw=1))
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=8.5)

    def arrow(x1, y1, x2, y2):
        ax.annotate("", (x2, y2), (x1, y1), arrowprops=dict(arrowstyle="->", color="#2d3748", lw=1.2))

    box(2, 50, 26, 7, "Binance WebSocket\n(trades publics)", "#e2e8f0")
    box(70, 50, 27, 7, "Binance REST\n(bougies clôturées)", "#e2e8f0")
    box(2, 38, 26, 7, "Producteur hôte\n(Python 3.12)", "#fefcbf")
    box(70, 38, 27, 7, "recover_minutes.py\n→ recovery.jsonl (contexte)", "#fefcbf")
    box(2, 26, 26, 7, "Kafka\nbinance.trades.realtime.v1", "#fed7d7")
    box(34, 17, 32, 28, "Spark 4.0 Structured Streaming\nune application, local[3]\n\nBronze → Silver → Gold\nbougies 1 min (watermark 2 min)\nprévision RF (ledger Delta)\nIF / K-Means / règle → alertes\ninstantané snapshot.json", "#c6f6d5")
    box(2, 4, 30, 8, "Contrôleur : CSV →\nPostgreSQL market.observations", "#bee3f8")
    box(38, 4, 24, 8, "Superset 4.1\n(vue market.live_status)", "#e9d8fd")
    box(70, 17, 27, 8, "binance-exporter\n→ Prometheus", "#bee3f8")
    box(70, 4, 27, 8, "Grafana\n(lecture anonyme)", "#e9d8fd")
    arrow(15, 50, 15, 45.5); arrow(15, 38, 15, 33.5); arrow(28.5, 29.5, 33.5, 29.5)
    arrow(83, 50, 83, 45.5); arrow(70, 41, 66.5, 38)
    arrow(40, 17, 20, 12.5); arrow(32.5, 8, 37.5, 8); arrow(66.5, 22, 69.5, 21)
    arrow(83, 17, 83, 12.5)
    ax.text(66, 13.5, "alertes Kafka\nbinance.anomalies.realtime.v1", fontsize=7, ha="center", color="#4a5568")
    save(fig, "fig1-architecture.png")


def ages():
    runs = [
        ("Référence 2 min\n21/12 01:12–01:47", load("20261221T005538Z/validation-summary-established.json")),
        ("Référence 2 min, reprise\n21/12 04:46–06:41", load("20261221T040345Z-reference-resume/validation-summary-established.json")),
        ("Clone neuf 2 min\n21/12 03:28–03:58", load("20261221T030000Z-clean-clone/resume-validation-summary.json")),
        ("Expérience 30 s (isolée)\n21/12 02:18–02:33", load("20261221T020800Z-watermark/wm30s-validation-summary-established.json")),
    ]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.2))
    labels = [r[0] for r in runs]
    med = [r[1]["BTCUSDT"]["candle_age_at_publication_s"]["median"] for r in runs]
    mx = [r[1]["BTCUSDT"]["candle_age_at_publication_s"]["max"] for r in runs]
    y = range(len(runs))
    a1.barh([i + 0.2 for i in y], med, 0.4, color=BLUE, label="médiane")
    a1.barh([i - 0.2 for i in y], mx, 0.4, color=GREY, label="max")
    a1.axvline(300, color=RED, ls="--", lw=1); a1.text(296, 3.35, "300 s : limite du contrôle", color=RED, fontsize=8, ha="right", va="center")
    a1.axvline(240, color=ORANGE, ls=":", lw=1); a1.text(236, 2.95, "240 s : validité continue", color=ORANGE, fontsize=8, ha="right", va="center")
    a1.set_yticks(list(y)); a1.set_yticklabels(labels, fontsize=8); a1.invert_yaxis()
    a1.set_xlabel("âge de la bougie à la publication (s)"); a1.legend(loc="upper center", bbox_to_anchor=(0.5, -0.18), ncol=2, fontsize=8, frameon=False)
    pct = [100 * r[1]["BTCUSDT"]["exact_without_valid_forecast"]["seconds"] / r[1]["BTCUSDT"]["exact_seconds_observed"] for r in runs]
    a2.barh(list(y), pct, 0.5, color=[RED if p > 10 else ORANGE if p > 0 else GREEN for p in pct])
    for i, p in enumerate(pct):
        a2.text(p + 0.8, i, f"{p:.1f} %".replace(".", ","), va="center", fontsize=8)
    a2.set_yticks(list(y)); a2.set_yticklabels([]); a2.invert_yaxis(); a2.set_xlim(0, 50)
    a2.set_xlabel("temps sans prévision valide, à la seconde (%)")
    fig.suptitle("Fraîcheur en régime établi (BTCUSDT ; ETHUSDT identique)", fontsize=11)
    save(fig, "fig2-fraicheur.png")


def decomposition():
    ref = load("20261221T005538Z/latency-decomposition.json")
    exp = load("20261221T020800Z-watermark/wm30s-latency-decomposition.json")
    fig, ax = plt.subplots(figsize=(10, 2.6))
    parts = [("watermark imposé", "imposed_watermark_s", GREY), ("jusqu'au lot Gold", "until_gold", ORANGE),
             ("calcul Gold", "gold_compute", BLUE), ("publication", "publication", GREEN)]
    for row, (name, d) in enumerate([("Référence 2 min", ref), ("Expérience 30 s", exp)]):
        left = 0
        for label, key, color in parts:
            v = d[key] if key == "imposed_watermark_s" else d[key]["median"]
            ax.barh(row, v, left=left, color=color, label=label if row == 0 else None)
            if v > 8:
                ax.text(left + v / 2, row, f"{v:.0f}", ha="center", va="center", color="white", fontsize=8)
            left += v
        ax.text(left + 3, row, f"{d['age_at_publication']['median']:.0f} s", va="center", fontsize=9)
    ax.set_yticks([0, 1]); ax.set_yticklabels(["Référence 2 min", "Expérience 30 s"]); ax.invert_yaxis()
    ax.set_xlabel("secondes (médianes)"); ax.legend(ncol=4, fontsize=8, loc="upper center", bbox_to_anchor=(0.5, -0.35), frameon=False)
    save(fig, "fig3-decomposition.png")


def reference_resume():
    folder = ROOT / ".delivery" / "evidence" / "20261221T040345Z"
    out = OUT / "fig4-reprise-reference-data.json"
    if folder.exists():
        rows = []
        for path in folder.glob("*.json"):
            if not re.match(r"(check|gate)-\d+\.json$", path.name):
                continue
            d = json.loads(path.read_text(encoding="utf-8"))
            age = d.get("measures", {}).get("BTCUSDT", {}).get("candle_age_seconds")
            rows.append([d["observed_at_utc"], age, d["passed"]])
        rows.sort()
        out.write_text(json.dumps({"source": ".delivery/evidence/20261221T040345Z/{check,gate}-N.json (non versionné)", "rows": rows}, indent=0), encoding="utf-8")
    rows = json.loads(out.read_text(encoding="utf-8"))["rows"]
    t = [datetime.fromisoformat(r[0]) for r in rows if r[1] is not None and r[1] < 1000]
    a = [r[1] for r in rows if r[1] is not None and r[1] < 1000]
    ok = [r[2] for r in rows if r[1] is not None and r[1] < 1000]
    fig, ax = plt.subplots(figsize=(10, 3.4))
    ax.scatter(t, a, s=7, c=[GREEN if o else RED for o in ok])
    ax.axhline(300, color=RED, ls="--", lw=1)
    start, est = datetime.fromisoformat("2026-12-21T04:03:45+00:00"), datetime.fromisoformat("2026-12-21T04:45:09+00:00")
    ax.axvspan(start, est, color=RED, alpha=0.08); ax.text(start, 395, " démarrage non conforme", fontsize=8, color=RED)
    ax.text(datetime.fromisoformat("2026-12-21T05:20:00+00:00"), 395, "régime établi : 225 / 231 contrôles réussis", fontsize=8, color=GREEN)
    ax.set_ylim(150, 410); ax.set_ylabel("âge de la bougie (s)")
    ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%H:%M"))
    ax.set_title("Reprise de la pile de référence, 21/12 (UTC) ; veille du PC à 06:41, non tracée", fontsize=10)
    save(fig, "fig4-reprise-reference.png")


def checks():
    clone = load("20261221T030000Z-clean-clone/resume-checks-summary.json")["counts"]
    full = load("20261221T040345Z-reference-resume/checks-summary-full-session.json")["counts"]
    est = load("20261221T040345Z-reference-resume/validation-summary-established.json")["checks"]
    data = [
        ("Clone neuf, régime établi\n(contrôle final inclus)", sum(clone[k]["passed"] for k in clone if k.endswith("established")), sum(clone[k]["failed"] for k in clone if k.endswith("established"))),
        ("Référence, démarrage 04:03–04:45", sum(full[k]["passed"] for k in full if k.endswith("startup")), sum(full[k]["failed"] for k in full if k.endswith("startup"))),
        ("Référence, régime établi 04:46–06:41", sum(v["passed"] for k, v in est.items() if k.endswith("established")), sum(v["failed"] for k, v in est.items() if k.endswith("established"))),
    ]
    fig, ax = plt.subplots(figsize=(9, 2.6))
    for i, (label, p, f) in enumerate(data):
        ax.barh(i, p, color=GREEN); ax.barh(i, f, left=p, color=RED)
        ax.text(p + f + 2, i, f"{p} réussi{'s' if p > 1 else ''} / {f} échoué{'s' if f > 1 else ''}", va="center", fontsize=8)
    ax.set_yticks(range(len(data))); ax.set_yticklabels([d[0] for d in data], fontsize=8); ax.invert_yaxis()
    ax.set_xlabel("contrôles d'acceptation"); ax.set_xlim(0, 300)
    save(fig, "fig5-controles.png")


def rf():
    text = (VW / "20261219T201814Z" / "RF_EVALUATION.md").read_text(encoding="utf-8")
    fig, ax = plt.subplots(figsize=(7, 3))
    # Values quoted in § 7 of the report from RF_EVALUATION.md (archived 19/12 test set).
    names = ["Aire sous la courbe PR", "ROC-AUC", "F1 au seuil"]
    rf_v, base_v = [0.02690, 0.87194, 0.08218], [0.03361, 0.84639, 0.02888]
    for v in rf_v + base_v:
        assert f"{v:.5f}".replace(".", ",") in text, v
    x = range(len(names))
    ax.bar([i - 0.2 for i in x], rf_v, 0.4, color=BLUE, label="Random Forest")
    ax.bar([i + 0.2 for i in x], base_v, 0.4, color=GREY, label="Baseline (volatilité récente)")
    for i in x:
        ax.text(i - 0.2, rf_v[i] + 0.02, f"{rf_v[i]:.3f}".replace(".", ","), ha="center", fontsize=8)
        ax.text(i + 0.2, base_v[i] + 0.02, f"{base_v[i]:.3f}".replace(".", ","), ha="center", fontsize=8)
    ax.set_xticks(list(x)); ax.set_xticklabels(names); ax.set_ylim(0, 1); ax.legend(fontsize=8)
    ax.set_title("Test archivé du 19/12 : 157 670 lignes, 387 positives", fontsize=10)
    save(fig, "fig6-rf-baseline.png")


if __name__ == "__main__":
    architecture(); ages(); decomposition(); reference_resume(); checks(); rf()
