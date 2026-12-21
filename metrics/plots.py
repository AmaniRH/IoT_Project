"""
Graphiques comparatifs (membre 3).

Lit results/summary/metrics_per_run.csv (produit par compute_metrics.py)
et crée des PNG dans results/summary/plots/ :
  - un graphique par métrique : barres groupées par scénario, une couleur par
    architecture, barre = moyenne, trait noir = écart-type ;
  - s7_timeline.png : messages arrivés au Cloud seconde par seconde pendant S7
    (on voit la coupure puis la reprise).

Exemple :
    python metrics/plots.py
"""

import os

import matplotlib

matplotlib.use("Agg")                  # pas de fenêtre : on écrit des fichiers
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SUMMARY = os.path.join(ROOT, "results", "summary")
OUT = os.path.join(SUMMARY, "plots")

# Couleur fixe par architecture (palette validée daltonisme, même ordre partout)
ARCHS = ["cloud_only", "edge_only", "hybrid"]
LABELS = {"cloud_only": "Cloud-only", "edge_only": "Edge-only", "hybrid": "Hybride"}
COLORS = {"cloud_only": "#257de0", "edge_only": "#f47230", "hybrid": "#00b894"}
TEXT, TEXT2, GRID = "#1f1f1f", "#6b6b6b", "#e6e6e6"

# (colonne, titre, unité, échelle log ?)
PLOTS = [
    ("latency_mean_ms", "Latence moyenne de décision", "ms (échelle log)", True),
    ("latency_p95_ms", "Latence de décision (95e percentile)", "ms (échelle log)", True),
    ("throughput_msg_s", "Débit de décision", "messages / s", False),
    ("delivery_rate_pct", "Taux de livraison", "%", False),
    ("loss_rate_pct", "Taux de perte", "%", False),
    ("wan_bytes", "Octets transmis sur le lien Edge → Cloud", "kilo-octets", False),
    ("edge_cpu_pct", "CPU de l'Edge", "%", False),
    ("cloud_cpu_pct", "CPU du Cloud", "%", False),
    ("edge_mem_mb", "Mémoire de l'Edge", "Mo", False),
    ("cloud_mem_mb", "Mémoire du Cloud", "Mo", False),
    ("recovery_time_s", "Temps de récupération après coupure (S7)", "s", False),
]

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": GRID, "axes.labelcolor": TEXT2,
    "xtick.color": TEXT2, "ytick.color": TEXT2, "axes.titlecolor": TEXT,
    "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False,
})


def bar_chart(df, col, title, unit, log):
    data = df.dropna(subset=[col])
    if col == "wan_bytes":
        data = data.assign(wan_bytes=data[col] / 1000)
    if data.empty:
        return None
    stats = data.groupby(["scenario", "architecture"])[col].agg(["mean", "std"]).fillna(0)
    scens = sorted(data["scenario"].unique())
    archs = [a for a in ARCHS if a in data["architecture"].unique()]

    fig, ax = plt.subplots(figsize=(max(5, 1.3 * len(scens) + 2), 3.8), dpi=150)
    width = 0.8 / len(archs)
    x = np.arange(len(scens))
    for i, arch in enumerate(archs):
        means = [stats["mean"].get((s, arch), np.nan) for s in scens]
        stds = [stats["std"].get((s, arch), 0) for s in scens]
        if log:                                   # log : pas de valeur <= 0
            means = [m if m and m > 0 else np.nan for m in means]
        ax.bar(x + (i - (len(archs) - 1) / 2) * width, means, width,
               color=COLORS[arch], label=LABELS[arch],
               edgecolor="white", linewidth=1.5)          # 2 px d'espace entre barres
        ax.errorbar(x + (i - (len(archs) - 1) / 2) * width, means, yerr=stds,
                    fmt="none", ecolor=TEXT, elinewidth=1, capsize=2)
    if log:
        ax.set_yscale("log")
    ax.set_xticks(x, scens)
    ax.set_ylabel(unit)
    ax.set_title(title, loc="left", fontweight="bold", pad=22)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)
    ax.legend(ncol=len(archs), frameon=False, loc="lower left",
              bbox_to_anchor=(0, 1.0), borderaxespad=0.2, handlelength=1, fontsize=9)
    fig.text(0.99, 0.01, "Barre = moyenne · trait = écart-type sur les répétitions",
             ha="right", fontsize=7.5, color=TEXT2)
    fig.tight_layout()
    path = os.path.join(OUT, f"{col}.png")
    fig.savefig(path)
    plt.close(fig)
    return path


def s7_timeline():
    """Messages capteurs arrivés au Cloud par seconde, 1re répétition de S7."""
    runs = pd.read_csv(os.path.join(ROOT, "results", "runs.csv"))
    runs = runs[(runs["scenario"] == "S7") & (runs["status"] == "ok")]
    if runs.empty:
        return None
    with open(os.path.join(ROOT, "results", "config_used.yaml"), encoding="utf-8") as f:
        outage = yaml.safe_load(f)["scenarios"]["S7"]["outage"]

    fig, ax = plt.subplots(figsize=(7, 3.6), dpi=150)
    duration = 0
    for arch in ["cloud_only", "hybrid"]:          # Edge-only n'envoie rien au Cloud
        r = runs[runs["architecture"] == arch].sort_values("repetition").head(1)
        if r.empty:
            continue
        r = r.iloc[0]
        path = os.path.join(ROOT, "results", "raw", f"{r['run_id']}_cloud.csv")
        if not os.path.exists(path):
            continue
        cloud = pd.read_csv(path)
        t = cloud["t_received"] - r["t_measure_start"]
        duration = r["t_end"] - r["t_measure_start"]
        bins = np.arange(0, duration + 6, 1)
        counts, _ = np.histogram(t, bins=bins)
        ax.plot(bins[:-1], counts, color=COLORS[arch], linewidth=2, label=LABELS[arch])
    ax.axvspan(outage[0], outage[1], color="#9c9c9c", alpha=0.15, linewidth=0)
    ax.text((outage[0] + outage[1]) / 2, ax.get_ylim()[1] * 0.92, "coupure réseau",
            ha="center", fontsize=9, color=TEXT2)
    ax.set_xlabel("temps depuis le début de la mesure (s)")
    ax.set_ylabel("messages reçus / s")
    ax.set_title("S7 : arrivées au Cloud pendant et après la coupure",
                 loc="left", fontweight="bold", pad=22)
    ax.legend(ncol=2, frameon=False, loc="lower left", bbox_to_anchor=(0, 1.0),
              borderaxespad=0.2, handlelength=1.5, fontsize=9)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)
    fig.text(0.99, 0.01, "Répétition 1 · Edge-only absent (aucun envoi au Cloud)",
             ha="right", fontsize=7.5, color=TEXT2)
    fig.tight_layout()
    out = os.path.join(OUT, "s7_timeline.png")
    fig.savefig(out)
    plt.close(fig)
    return out


def main():
    df = pd.read_csv(os.path.join(SUMMARY, "metrics_per_run.csv"))
    os.makedirs(OUT, exist_ok=True)
    made = [bar_chart(df, *p) for p in PLOTS] + [s7_timeline()]
    made = [m for m in made if m]
    print(f"{len(made)} graphiques créés dans {OUT}")


if __name__ == "__main__":
    main()