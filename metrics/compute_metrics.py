"""
Calcul des métriques (membre 3).

Lit results/runs.csv et les CSV de results/raw/, puis produit :
  results/summary/metrics_per_run.csv  -> une ligne par exécution
  results/summary/summary.csv          -> moyenne et écart-type par (architecture, scénario)
  results/summary/summary_table.csv    -> même chose en texte "moyenne ± écart-type"

Seuls les messages CRÉÉS dans la fenêtre de mesure [t_measure_start, t_end[
sont comptés (le warm-up est ignoré).

Point de décision (décision commune n°6) :
  cloud_only -> Cloud     edge_only -> Edge     hybrid -> Edge

Exemple :
    python metrics/compute_metrics.py
"""

import os

import numpy as np
import pandas as pd
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW = os.path.join(ROOT, "results", "raw")
OUT = os.path.join(ROOT, "results", "summary")

DECISION_AT = {"cloud_only": "cloud", "edge_only": "edge", "hybrid": "edge"}

# Métriques reprises dans le résumé (nom de colonne -> libellé)
METRICS = {
    "latency_mean_ms": "Latence moyenne (ms)",
    "latency_p95_ms": "Latence P95 (ms)",
    "throughput_msg_s": "Débit (msg/s)",
    "delivery_rate_pct": "Taux de livraison (%)",
    "loss_rate_pct": "Taux de perte (%)",
    "wan_bytes": "Octets transmis Edge->Cloud",
    "wan_bytes_per_msg": "Octets WAN par message capteur",
    "cloud_latency_mean_ms": "Latence d'arrivée au Cloud (ms)",
    "edge_cpu_pct": "CPU Edge (%)",
    "cloud_cpu_pct": "CPU Cloud (%)",
    "edge_mem_mb": "Mémoire Edge (Mo)",
    "cloud_mem_mb": "Mémoire Cloud (Mo)",
    "recovery_time_s": "Temps de récupération (s)",
    "events_detected": "Événements détectés",
}


def read(run_id, component):
    path = os.path.join(RAW, f"{run_id}_{component}.csv")
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        return pd.DataFrame()
    return pd.read_csv(path)


def in_window(df, col, t0, t1):
    return df[(df[col] >= t0) & (df[col] < t1)] if len(df) else df


def recovery_time(arch, cloud, t_outage_end):
    """
    Temps entre le retour du lien et l'arrivée au Cloud du premier message
    créé APRÈS la coupure. Comme le lien est FIFO, ce message n'arrive
    qu'une fois le retard accumulé (buffer) écoulé : le système est revenu
    à la normale.
    Edge-only ne dépend pas du lien : sa décision n'est jamais interrompue -> 0.
    """
    if arch == "edge_only":
        return 0.0
    if not len(cloud):
        return np.nan
    fresh = cloud[cloud["t_created"] >= t_outage_end]
    if not len(fresh):
        return np.nan
    return fresh["t_received"].min() - t_outage_end


def run_metrics(run, cfg):
    rid, arch = run["run_id"], run["architecture"]
    t0, t1 = run["t_measure_start"], run["t_end"]
    duration = t1 - t0

    devices = in_window(read(rid, "devices"), "t_created", t0, t1)
    edge = read(rid, "edge")
    cloud = read(rid, "cloud")
    net = read(rid, "network")
    res = read(rid, "resources")

    sent_ids = set(devices["message_id"]) if len(devices) else set()
    sent = len(sent_ids)

    # --- Décisions prises sur les messages de la fenêtre ----------------------
    dec = edge if DECISION_AT[arch] == "edge" else cloud
    if len(dec):
        dec = dec[dec["t_decision"].notna() & dec["message_id"].isin(sent_ids)]
        dec = dec.drop_duplicates("message_id")
    decided = len(dec)
    lat = (dec["t_decision"] - dec["t_created"]) * 1000 if decided else pd.Series(dtype=float)

    # --- Arrivée au Cloud (données capteurs uniquement, hors résumés) --------
    cl = cloud[cloud["message_id"].isin(sent_ids)] if len(cloud) else cloud
    cloud_lat = (cl["t_received"] - cl["t_created"]) * 1000 if len(cl) else pd.Series(dtype=float)

    # --- Trafic WAN (Edge -> Cloud) pendant la fenêtre ------------------------
    wan = net[net["in_measure_window"] == 1] if len(net) else net
    wan_bytes = int(wan["size_bytes"].sum()) if len(wan) else 0

    # --- Ressources pendant la fenêtre ----------------------------------------
    res = in_window(res, "t", t0, t1)

    def res_mean(comp, col):
        r = res[res["component"] == comp][col] if len(res) else []
        return float(np.mean(r)) if len(r) else np.nan

    # --- Récupération (seulement si le scénario a une coupure) ---------------
    outage = cfg["scenarios"][run["scenario"]]["outage"]
    rec = recovery_time(arch, cloud, t0 + outage[1]) if outage else np.nan

    return {
        "run_id": rid, "architecture": arch, "scenario": run["scenario"],
        "repetition": run["repetition"], "seed": run["seed"], "devices": run["devices"],
        "messages_sent": sent,
        "messages_decided": decided,
        "latency_mean_ms": lat.mean() if decided else np.nan,
        "latency_p95_ms": lat.quantile(0.95) if decided else np.nan,
        "throughput_msg_s": decided / duration,
        "delivery_rate_pct": 100 * decided / sent if sent else np.nan,
        "loss_rate_pct": 100 * (sent - decided) / sent if sent else np.nan,
        "wan_bytes": wan_bytes,
        "wan_bytes_per_msg": wan_bytes / sent if sent else np.nan,
        "cloud_latency_mean_ms": cloud_lat.mean() if len(cloud_lat) else np.nan,
        "edge_cpu_pct": res_mean("edge", "cpu_percent"),
        "cloud_cpu_pct": res_mean("cloud", "cpu_percent"),
        "edge_mem_mb": res_mean("edge", "mem_mb"),
        "cloud_mem_mb": res_mean("cloud", "mem_mb"),
        "recovery_time_s": rec,
        "events_detected": int(dec["detected"].sum()) if decided else 0,
    }


def main():
    runs = pd.read_csv(os.path.join(ROOT, "results", "runs.csv"))
    runs = runs[runs["status"] == "ok"].drop_duplicates("run_id", keep="last")
    with open(os.path.join(ROOT, "results", "config_used.yaml"), encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    per_run = pd.DataFrame([run_metrics(r, cfg) for _, r in runs.iterrows()])
    os.makedirs(OUT, exist_ok=True)
    per_run.to_csv(os.path.join(OUT, "metrics_per_run.csv"), index=False)

    # Moyenne et écart-type sur les répétitions
    keys = ["architecture", "scenario"]
    cols = list(METRICS)
    agg = per_run.groupby(keys)[cols].agg(["mean", "std"])
    agg.columns = [f"{m}_{s}" for m, s in agg.columns]
    agg.insert(0, "n_runs", per_run.groupby(keys).size())
    agg = agg.reset_index()
    agg.to_csv(os.path.join(OUT, "summary.csv"), index=False)

    # Version lisible "moyenne ± écart-type" pour le rapport
    table = agg[keys + ["n_runs"]].copy()
    for m, label in METRICS.items():
        mean, std = agg[f"{m}_mean"], agg[f"{m}_std"].fillna(0)
        table[label] = [("—" if pd.isna(a) else f"{a:.2f} ± {b:.2f}") for a, b in zip(mean, std)]
    table.to_csv(os.path.join(OUT, "summary_table.csv"), index=False, encoding="utf-8-sig")

    print(f"{len(per_run)} exécutions analysées -> {OUT}")
    show = ["architecture", "scenario", "latency_mean_ms", "delivery_rate_pct",
            "wan_bytes", "recovery_time_s"]
    print(per_run[show].round(2).to_string(index=False))


if __name__ == "__main__":
    main()