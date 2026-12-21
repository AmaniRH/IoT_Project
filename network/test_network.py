"""
Test rapide du simulateur réseau (membre 3), sans attendre le travail des autres.

Il joue le rôle de l'Edge (publie sur iot/edge/out) et du Cloud
(écoute iot/cloud/in), puis affiche ce que le réseau a réellement fait.

Prérequis : Mosquitto lancé, et dans un autre terminal :
    python network/network_simulator.py --scenario S4 --seed 1 --run-id test --t0 <T0>
Plus simple : lancer seulement ce script, il démarre le simulateur lui-même :
    python network/test_network.py --scenario S4
"""

import argparse
import json
import statistics
import subprocess
import sys
import time

import paho.mqtt.client as mqtt

p = argparse.ArgumentParser()
p.add_argument("--scenario", default="S4")
p.add_argument("--rate", type=int, default=20, help="messages par seconde envoyés")
p.add_argument("--seconds", type=int, default=8)
p.add_argument("--config", default="experiments/scenarios.yaml")
a = p.parse_args()

received = {}


def on_message(client, userdata, msg):
    data = json.loads(msg.payload)
    received[data["message_id"]] = time.time() - data["timestamp"]


# Le simulateur démarre avec t0 = maintenant - warmup, pour mesurer tout de suite
t0 = time.time() - 10
net = subprocess.Popen([sys.executable, "network/network_simulator.py",
                        "--scenario", a.scenario, "--seed", "1", "--run-id", f"test_{a.scenario}",
                        "--t0", str(t0), "--config", a.config])
time.sleep(1.5)

cloud = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="test_cloud")
cloud.on_message = on_message
cloud.connect("localhost", 1883)
cloud.subscribe("iot/cloud/in", qos=1)
cloud.loop_start()

edge = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="test_edge")
edge.connect("localhost", 1883)
edge.loop_start()

sent = 0
end = time.time() + a.seconds
while time.time() < end:
    msg = {"device_id": "dev_001", "message_id": f"dev_001-{sent:06d}", "seq": sent,
           "timestamp": time.time(), "temperature": 25.0, "humidity": 50.0}
    edge.publish("iot/edge/out", json.dumps(msg), qos=1)
    sent += 1
    time.sleep(1 / a.rate)

time.sleep(3)          # laisser arriver les derniers messages
net.terminate()
lat = list(received.values())
print(f"\n=== Scénario {a.scenario} ===")
print(f"Envoyés : {sent} | reçus : {len(lat)} | livraison : {100 * len(lat) / sent:.1f} %")
if lat:
    print(f"Latence réseau moyenne : {1000 * statistics.mean(lat):.1f} ms "
          f"(min {1000 * min(lat):.1f}, max {1000 * max(lat):.1f})")