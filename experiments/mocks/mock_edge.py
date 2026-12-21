"""
MOCK de l'Edge Gateway (membre 2).
  cloud_only : relaie tout vers le Cloud, ne décide pas
  edge_only  : valide + détecte + décide localement, n'envoie rien
  hybrid     : valide + détecte localement, envoie au Cloud les événements
               et une moyenne par appareil toutes les 10 s
Pendant une coupure (status "down"), les messages à envoyer sont mis en buffer.
"""

import collections
import json
import threading
import time

import paho.mqtt.client as mqtt

from mock_common import (TOPIC_EDGE_OUT, TOPIC_EVENTS, TOPIC_STATUS, TOPIC_TELEMETRY,
                         MessageLog, run_until_stop, detect, is_valid, parse_args, stop_on_sigterm)

a = parse_args()
stop_on_sigterm()
log = MessageLog(a, "edge")
seen = set()
buffer = collections.deque(maxlen=10000)
link_up = True
sums = collections.defaultdict(lambda: [0.0, 0])
lock = threading.Lock()


def send(client, payload):
    with lock:
        if link_up:
            client.publish(TOPIC_EDGE_OUT, payload, qos=1)
        else:
            buffer.append(payload)


def on_connect(client, userdata, flags, rc, props):
    client.subscribe(TOPIC_TELEMETRY, qos=1)
    client.subscribe(TOPIC_STATUS, qos=1)


def on_message(client, userdata, msg):
    global link_up
    if msg.topic == TOPIC_STATUS:
        with lock:
            link_up = msg.payload == b"up"
            pending = list(buffer) if link_up else []
            if link_up:
                buffer.clear()
        for p in pending:                       # reprise : on vide le buffer
            client.publish(TOPIC_EDGE_OUT, p, qos=1)
        return

    t_rx = time.time()
    m = json.loads(msg.payload)
    if a.architecture == "cloud_only":
        send(client, msg.payload)               # pas de décision à l'Edge
        log.write(m.get("device_id"), m.get("message_id"), m.get("timestamp"),
                  t_rx, None, len(msg.payload), None)
        return

    if not is_valid(m) or m["message_id"] in seen:
        return
    seen.add(m["message_id"])
    event = detect(m)
    t_dec = time.time()
    log.write(m["device_id"], m["message_id"], m["timestamp"], t_rx, t_dec,
              len(msg.payload), event)
    if event:
        client.publish(TOPIC_EVENTS, msg.payload, qos=1)
    if a.architecture == "hybrid":
        s = sums[m["device_id"]]
        s[0] += m["temperature"]
        s[1] += 1
        if event:
            send(client, msg.payload)


def summaries(client):
    """Hybrid : une moyenne par appareil toutes les 10 s."""
    while True:
        time.sleep(10)
        now = time.time()
        for dev, (total, n) in list(sums.items()):
            if n:
                send(client, json.dumps({"type": "summary", "device_id": dev,
                                         "message_id": f"{dev}-sum-{int(now)}",
                                         "timestamp": now, "avg_temperature": total / n,
                                         "count": n}))
        sums.clear()


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"edge_{a.run_id}")
client.on_connect = on_connect
client.on_message = on_message
client.connect(a.broker, 1883)
if a.architecture == "hybrid":
    threading.Thread(target=summaries, args=(client,), daemon=True).start()
try:
    run_until_stop(client, a.t_stop)
finally:
    log.close()
