"""
Simulateur réseau (membre 3) — lien WAN Edge -> Cloud.

Rôle : lire les messages publiés par l'Edge sur `iot/edge/out`, leur appliquer
RÉELLEMENT les conditions du scénario, puis les republier sur `iot/cloud/in`.

  - délai      : chaque message est retenu `delay_ms` avant d'être livré
  - perte      : chaque message est supprimé avec la probabilité `loss`
  - débit      : le lien envoie un message à la fois ; un message de N octets
                 occupe le lien N*8/débit secondes (les suivants attendent)
  - coupure    : entre t=début et t=fin (après le début de la mesure),
                 rien ne passe ; l'état "down"/"up" est publié sur
                 `iot/network/status` pour que l'Edge mette en buffer.

Chaque message traité est écrit dans un CSV (forwarded / dropped_*).

Exemple :
    python network/network_simulator.py --scenario S5 --seed 3 --run-id hybrid_S5_r3
"""

import argparse
import csv
import heapq
import json
import os
import random
import signal
import threading
import time

import paho.mqtt.client as mqtt
import yaml

TOPIC_IN = "iot/edge/out"
TOPIC_OUT = "iot/cloud/in"
TOPIC_STATUS = "iot/network/status"


# ---------------------------------------------------------------------------
# 1) Le modèle du lien, sans MQTT (donc testable seul)
# ---------------------------------------------------------------------------
class NetworkLink:
    """Décide, pour chaque message, s'il est perdu ou à quel instant il sera livré."""

    def __init__(self, delay_ms, loss, bandwidth_kbps, outage, t_measure_start,
                 seed, max_queue=2000):
        self.delay = delay_ms / 1000.0
        self.loss = loss
        self.bandwidth_bps = bandwidth_kbps * 1000.0
        self.max_queue = max_queue
        self.rng = random.Random(seed)          # seed fixe -> pertes reproductibles
        self.link_free_at = 0.0                 # instant où le lien redevient libre
        self.in_flight = 0                      # messages en attente de livraison
        if outage:
            self.outage_start = t_measure_start + outage[0]
            self.outage_end = t_measure_start + outage[1]
        else:
            self.outage_start = self.outage_end = None

    def is_down(self, now):
        return self.outage_start is not None and self.outage_start <= now < self.outage_end

    def process(self, size_bytes, now):
        """Renvoie ("forwarded", t_livraison) ou ("dropped_xxx", None)."""
        if self.is_down(now):
            return "dropped_outage", None
        if self.loss > 0 and self.rng.random() < self.loss:
            return "dropped_loss", None
        if self.in_flight >= self.max_queue:
            return "dropped_queue", None        # file pleine (débit trop faible)

        # Temps d'émission sur le lien = taille / débit (sérialisation)
        tx_time = size_bytes * 8 / self.bandwidth_bps
        start = max(now, self.link_free_at)     # attendre que le lien soit libre
        self.link_free_at = start + tx_time
        self.in_flight += 1
        return "forwarded", self.link_free_at + self.delay

    def delivered(self):
        self.in_flight -= 1


# ---------------------------------------------------------------------------
# 2) Le service MQTT autour du modèle
# ---------------------------------------------------------------------------
class NetworkSimulator:
    def __init__(self, cfg, run_id, log_path, broker, port, t0, t_stop=None):
        sc = cfg["scenario"]
        d = cfg["defaults"]
        self.t_measure_start = t0 + d["warmup_s"]
        self.t_end = self.t_measure_start + d["duration_s"]
        self.t_stop = t_stop or self.t_end + 5      # + quelques s pour vider la file
        self.qos = d["qos"]
        self.run_id = run_id
        self.link = NetworkLink(sc["delay_ms"], sc["loss"], sc["bandwidth_kbps"],
                                sc["outage"], self.t_measure_start, cfg["seed"],
                                d.get("max_queue", 2000))

        self.queue = []                    # tas (t_livraison, n, payload, id, t_in)
        self.counter = 0
        self.cv = threading.Condition()
        self.running = True
        self.link_up = None

        os.makedirs(os.path.dirname(log_path) or ".", exist_ok=True)
        self.log_file = open(log_path, "w", newline="", encoding="utf-8")
        self.log = csv.writer(self.log_file)
        self.log.writerow(["run_id", "message_id", "action", "size_bytes",
                           "t_in", "t_out", "in_measure_window"])
        self.log_lock = threading.Lock()

        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                  client_id=f"netsim_{run_id}")
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.client.connect(broker, port)

    # --- MQTT -------------------------------------------------------------
    def on_connect(self, client, userdata, flags, reason_code, properties):
        client.subscribe(TOPIC_IN, qos=self.qos)
        self.publish_status(time.time())

    def on_message(self, client, userdata, msg):
        now = time.time()
        payload = msg.payload
        try:
            message_id = json.loads(payload).get("message_id", "")
        except (ValueError, AttributeError):
            message_id = ""
        action, t_deliver = self.link.process(len(payload), now)
        if action == "forwarded":
            with self.cv:
                heapq.heappush(self.queue, (t_deliver, self.counter, payload, message_id, now))
                self.counter += 1
                self.cv.notify()
        else:
            self.write_log(message_id, action, len(payload), now, "")

    def publish_status(self, now):
        up = not self.link.is_down(now)
        if up != self.link_up:
            self.link_up = up
            self.client.publish(TOPIC_STATUS, "up" if up else "down", qos=1, retain=True)
            print(f"[netsim] lien {'UP' if up else 'DOWN'} à t={now - self.t_measure_start:.1f}s")

    # --- Livraison ---------------------------------------------------------
    def delivery_loop(self):
        """Publie chaque message quand son instant de livraison est atteint."""
        while self.running:
            with self.cv:
                if not self.queue:
                    self.cv.wait(timeout=0.05)
                    continue
                t_deliver = self.queue[0][0]
                wait = t_deliver - time.time()
                if wait > 0:
                    self.cv.wait(timeout=min(wait, 0.05))
                    continue
                _, _, payload, message_id, t_in = heapq.heappop(self.queue)
            self.client.publish(TOPIC_OUT, payload, qos=self.qos)
            self.link.delivered()
            self.write_log(message_id, "forwarded", len(payload), t_in, time.time())

    def write_log(self, message_id, action, size, t_in, t_out):
        in_window = self.t_measure_start <= t_in < self.t_end
        with self.log_lock:
            self.log.writerow([self.run_id, message_id, action, size,
                               f"{t_in:.6f}", f"{t_out:.6f}" if t_out else "", int(in_window)])
            self.log_file.flush()

    # --- Boucle principale -------------------------------------------------
    def run(self):
        # Un SIGTERM demande simplement l'arrêt : le CSV est fermé proprement
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "running", False))
        self.client.loop_start()
        worker = threading.Thread(target=self.delivery_loop, daemon=True)
        worker.start()
        try:
            while self.running and time.time() < self.t_stop:
                self.publish_status(time.time())
                time.sleep(0.1)
        except KeyboardInterrupt:
            pass
        finally:
            self.running = False
            worker.join(timeout=1)
            self.client.loop_stop()
            self.client.disconnect()
            self.log_file.close()
            print(f"[netsim] terminé, {self.counter} messages transmis")


def load_config(path, scenario, seed):
    with open(path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    return {"defaults": cfg["defaults"], "scenario": cfg["scenarios"][scenario], "seed": seed}


def main():
    p = argparse.ArgumentParser(description="Simulateur réseau Edge -> Cloud")
    p.add_argument("--scenario", required=True, help="S1 ... S7")
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--config", default="experiments/scenarios.yaml")
    p.add_argument("--log-dir", default="results/raw")
    p.add_argument("--broker", default="localhost")
    p.add_argument("--port", type=int, default=1883)
    p.add_argument("--t0", type=float, default=None,
                   help="instant de départ commun (time.time()) donné par le runner")
    p.add_argument("--t-stop", type=float, default=None, help="heure d'arrêt (runner)")
    a = p.parse_args()

    cfg = load_config(a.config, a.scenario, a.seed)
    t0 = a.t0 if a.t0 is not None else time.time()
    log_path = os.path.join(a.log_dir, f"{a.run_id}_network.csv")
    NetworkSimulator(cfg, a.run_id, log_path, a.broker, a.port, t0, a.t_stop).run()


if __name__ == "__main__":
    main()