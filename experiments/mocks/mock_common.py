"""
Outils partagés par les mocks (composants de remplacement pour tester le runner).
Les vrais composants des membres 1 et 2 doivent respecter le même contrat.
"""

import argparse
import csv
import os
import signal
import threading
import time

TOPIC_TELEMETRY = "iot/devices/+/telemetry"
TOPIC_EDGE_OUT = "iot/edge/out"
TOPIC_CLOUD_IN = "iot/cloud/in"
TOPIC_EVENTS = "iot/events"
TOPIC_STATUS = "iot/network/status"

TEMP_THRESHOLD = 30.0       # règle de détection commune
REQUIRED = ("device_id", "message_id", "timestamp", "temperature", "humidity")

MESSAGE_FIELDS = ["run_id", "architecture", "scenario", "repetition", "seed", "component",
                  "device_id", "message_id", "t_created", "t_received", "t_decision",
                  "size_bytes", "detected"]


def parse_args():
    p = argparse.ArgumentParser()
    for name in ("--run-id", "--architecture", "--scenario", "--log-dir", "--broker"):
        p.add_argument(name, default="localhost" if name == "--broker" else None)
    for name in ("--repetition", "--seed", "--devices"):
        p.add_argument(name, type=int)
    for name in ("--t0", "--t-measure-start", "--t-end", "--t-stop"):
        p.add_argument(name, type=float)
    return p.parse_known_args()[0]


def stop_on_sigterm():
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt))


def run_until_stop(client, t_stop):
    """Fait tourner le client MQTT jusqu'à t_stop, puis rend la main."""
    client.loop_start()
    try:
        while time.time() < t_stop:
            time.sleep(0.1)
    except KeyboardInterrupt:
        pass
    client.loop_stop()


def is_valid(m):
    """Validation commune : champs présents et valeurs plausibles."""
    if not all(k in m for k in REQUIRED):
        return False
    return -40 <= m["temperature"] <= 85 and 0 <= m["humidity"] <= 100


def detect(m):
    return m["temperature"] > TEMP_THRESHOLD


class MessageLog:
    """Écrit <log-dir>/<run-id>_<component>.csv avec les colonnes communes."""

    def __init__(self, args, component):
        self.a = args
        self.component = component
        os.makedirs(args.log_dir, exist_ok=True)
        self.f = open(os.path.join(args.log_dir, f"{args.run_id}_{component}.csv"),
                      "w", newline="", encoding="utf-8")
        self.w = csv.writer(self.f)
        self.w.writerow(MESSAGE_FIELDS)
        self.lock = threading.Lock()

    def write(self, device_id, message_id, t_created, t_received, t_decision, size, detected):
        a = self.a
        with self.lock:
            self.w.writerow([a.run_id, a.architecture, a.scenario, a.repetition, a.seed,
                             self.component, device_id, message_id,
                             f"{t_created:.6f}" if t_created else "",
                             f"{t_received:.6f}" if t_received else "",
                             f"{t_decision:.6f}" if t_decision else "",
                             size, "" if detected is None else int(detected)])
            self.f.flush()

    def close(self):
        self.f.close()
