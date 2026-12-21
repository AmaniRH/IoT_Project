"""
Runner automatique des expériences (membre 3).

Lance les 3 architectures x 7 scénarios x 10 répétitions = 210 exécutions.
Pour chaque exécution :
  1. démarre Cloud, simulateur réseau, Edge puis appareils (sous-processus) ;
  2. mesure CPU et mémoire de chaque composant toutes les secondes (psutil) ;
  3. arrête tout à la fin et note l'exécution dans results/runs.csv.

Une exécution déjà terminée (présente dans runs.csv avec status=ok) est sautée :
on peut donc arrêter le runner (Ctrl+C) et le relancer plus tard.

Exemples :
    python experiments/run_all.py                      # les 210 exécutions
    python experiments/run_all.py --quick --mock       # test rapide avec les mocks
    python experiments/run_all.py --scenarios S1 S7 --reps 2
    python experiments/run_all.py --dry-run            # affiche le plan sans rien lancer

CONTRAT pour les membres 1 et 2 : chaque composant est lancé avec
    --run-id --architecture --scenario --repetition --seed --devices
    --t0 --t-measure-start --t-end --t-stop --log-dir --broker
(il peut ignorer ceux dont il n'a pas besoin) et écrit son CSV dans
    <log-dir>/<run-id>_<composant>.csv
Les appareils arrêtent d'envoyer à --t-end ; chaque composant QUITTE SEUL
à --t-stop (= t-end + 5 s, pour recevoir les derniers messages).
"""

import argparse
import csv
import os
import socket
import subprocess
import sys
import time

import psutil
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Scripts des composants (vrais ou mocks)
COMPONENTS = {
    "real": {
        "cloud": "cloud/cloud_simulator.py",
        "edge": "edge/edge_gateway.py",
        "devices": "devices/device_simulator.py",
    },
    "mock": {
        "cloud": "experiments/mocks/mock_cloud.py",
        "edge": "experiments/mocks/mock_edge.py",
        "devices": "experiments/mocks/mock_devices.py",
    },
}
NETWORK = "network/network_simulator.py"
STARTUP_S = 3      # temps laissé aux composants pour se connecter au broker
DRAIN_S = 5        # temps après la fin pour laisser arriver les derniers messages

RUNS_FIELDS = ["run_id", "architecture", "scenario", "repetition", "seed", "devices",
               "t0", "t_measure_start", "t_end", "status"]


def load_config(path, quick):
    with open(path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    if quick:
        # Mode test : exécutions courtes, coupure S7 ramenée à l'échelle
        cfg["defaults"]["warmup_s"] = 2
        cfg["defaults"]["duration_s"] = 12
        for sc in cfg["scenarios"].values():
            if sc["outage"]:
                sc["outage"] = [4, 8]
    return cfg


def done_runs(path):
    if not os.path.exists(path):
        return set()
    with open(path, encoding="utf-8") as f:
        return {r["run_id"] for r in csv.DictReader(f) if r["status"] == "ok"}


def append_run(path, row):
    new = not os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=RUNS_FIELDS)
        if new:
            w.writeheader()
        w.writerow(row)


def monitor(procs, run_id, t_end, out_path):
    """Mesure CPU (%) et mémoire (Mo) de chaque composant, chaque seconde."""
    ps = {}
    for name, p in procs.items():
        try:
            ps[name] = psutil.Process(p.pid)
            ps[name].cpu_percent(None)          # premier appel = initialisation
        except psutil.NoSuchProcess:
            pass
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["run_id", "component", "t", "cpu_percent", "mem_mb"])
        while time.time() < t_end:
            time.sleep(1)
            now = time.time()
            for name, proc in ps.items():
                try:
                    w.writerow([run_id, name, f"{now:.3f}", proc.cpu_percent(None),
                                round(proc.memory_info().rss / 1e6, 2)])
                except psutil.NoSuchProcess:
                    pass
            f.flush()


def stop(procs, timeout=10):
    """Attend que les composants quittent seuls ; sinon arrêt forcé."""
    deadline = time.time() + timeout
    for p in procs.values():
        try:
            p.wait(timeout=max(0.1, deadline - time.time()))
        except subprocess.TimeoutExpired:
            p.kill()


def run_one(arch, scen, rep, seed, cfg, config_path, scripts, log_dir, broker):
    d = cfg["defaults"]
    sc = cfg["scenarios"][scen]
    run_id = f"{arch}_{scen}_r{rep:02d}"
    t0 = time.time() + STARTUP_S
    t_measure = t0 + d["warmup_s"]
    t_end = t_measure + d["duration_s"]
    t_stop = t_end + DRAIN_S

    common = ["--run-id", run_id, "--architecture", arch, "--scenario", scen,
              "--repetition", str(rep), "--seed", str(seed), "--devices", str(sc["devices"]),
              "--t0", str(t0), "--t-measure-start", str(t_measure), "--t-end", str(t_end),
              "--t-stop", str(t_stop), "--log-dir", log_dir, "--broker", broker]
    py = sys.executable
    procs = {}
    status = "ok"
    try:
        # Ordre : récepteurs d'abord, appareils en dernier
        procs["cloud"] = subprocess.Popen([py, scripts["cloud"]] + common, cwd=ROOT)
        procs["network"] = subprocess.Popen(
            [py, NETWORK, "--scenario", scen, "--seed", str(seed), "--run-id", run_id,
             "--config", config_path, "--log-dir", log_dir, "--t0", str(t0),
             "--t-stop", str(t_stop), "--broker", broker], cwd=ROOT)
        procs["edge"] = subprocess.Popen([py, scripts["edge"]] + common, cwd=ROOT)
        time.sleep(1)
        procs["devices"] = subprocess.Popen([py, scripts["devices"]] + common, cwd=ROOT)

        monitor(procs, run_id, t_stop,
                os.path.join(log_dir, f"{run_id}_resources.csv"))

        stop(procs)
        crashed = [n for n, p in procs.items() if p.returncode != 0]
        if crashed:
            status = "error:" + "+".join(crashed)
    except KeyboardInterrupt:
        status = "interrupted"
        for p in procs.values():
            p.kill()
        raise
    finally:
        append_run(os.path.join(ROOT, "results", "runs.csv"),
                   {"run_id": run_id, "architecture": arch, "scenario": scen,
                    "repetition": rep, "seed": seed, "devices": sc["devices"],
                    "t0": f"{t0:.3f}", "t_measure_start": f"{t_measure:.3f}",
                    "t_end": f"{t_end:.3f}", "status": status})
    return status


def main():
    p = argparse.ArgumentParser(description="Lance toutes les expériences")
    p.add_argument("--config", default="experiments/scenarios.yaml")
    p.add_argument("--architectures", nargs="+", default=None)
    p.add_argument("--scenarios", nargs="+", default=None)
    p.add_argument("--reps", type=int, default=None, help="nombre de répétitions")
    p.add_argument("--mock", action="store_true", help="utiliser les composants mocks")
    p.add_argument("--quick", action="store_true", help="exécutions courtes (test)")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--broker", default="localhost")
    a = p.parse_args()

    os.chdir(ROOT)
    try:
        socket.create_connection((a.broker, 1883), timeout=3).close()
    except OSError:
        sys.exit(f"ERREUR : aucun broker MQTT sur {a.broker}:1883. Lancez Mosquitto d'abord.")
    cfg = load_config(a.config, a.quick)
    d = cfg["defaults"]
    archs = a.architectures or cfg["architectures"]
    scens = a.scenarios or list(cfg["scenarios"])
    reps = a.reps or d["repetitions"]
    scripts = COMPONENTS["mock" if a.mock else "real"]

    log_dir = os.path.join("results", "raw")
    os.makedirs(log_dir, exist_ok=True)
    # Copie de la config réellement utilisée (traçabilité + mode quick)
    used_config = os.path.join("results", "config_used.yaml")
    with open(used_config, "w", encoding="utf-8") as f:
        yaml.safe_dump(cfg, f, allow_unicode=True, sort_keys=False)

    # Ordre : répétition -> scénario -> architecture (les 3 architectures
    # passent l'une après l'autre dans les mêmes conditions)
    plan = [(arch, scen, rep, d["seeds"][rep - 1])
            for rep in range(1, reps + 1) for scen in scens for arch in archs]
    already = done_runs(os.path.join("results", "runs.csv"))
    todo = [x for x in plan if f"{x[0]}_{x[1]}_r{x[2]:02d}" not in already]

    per_run = STARTUP_S + d["warmup_s"] + d["duration_s"] + DRAIN_S + 6
    print(f"{len(plan)} exécutions prévues, {len(todo)} à faire "
          f"(~{len(todo) * per_run / 60:.0f} min)")
    if a.dry_run:
        for arch, scen, rep, seed in todo:
            print(f"  {arch:10s} {scen} répétition {rep:2d} seed {seed}")
        return

    for i, (arch, scen, rep, seed) in enumerate(todo, 1):
        print(f"[{i}/{len(todo)}] {arch} {scen} r{rep} (seed {seed}) ...", flush=True)
        status = run_one(arch, scen, rep, seed, cfg, used_config, scripts, log_dir, a.broker)
        print(f"    -> {status}")
        time.sleep(2)      # le broker se vide entre deux exécutions


if __name__ == "__main__":
    main()