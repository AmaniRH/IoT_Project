"""
MOCK du Cloud Simulator (membre 2).
  cloud_only : valide + détecte (décision prise ici) + stocke
  hybrid     : stocke les événements et résumés reçus de l'Edge
  edge_only  : ne reçoit rien (lancé quand même pour garder le même protocole)
"""

import json
import time

import paho.mqtt.client as mqtt

from mock_common import (TOPIC_CLOUD_IN, MessageLog, run_until_stop, detect, is_valid, parse_args,
                         stop_on_sigterm)

a = parse_args()
stop_on_sigterm()
log = MessageLog(a, "cloud")
seen = set()


def on_connect(client, userdata, flags, rc, props):
    client.subscribe(TOPIC_CLOUD_IN, qos=1)


def on_message(client, userdata, msg):
    t_rx = time.time()
    m = json.loads(msg.payload)
    if m.get("message_id") in seen:
        return
    seen.add(m.get("message_id"))
    if a.architecture == "cloud_only":
        if not is_valid(m):
            return
        event = detect(m)
        log.write(m["device_id"], m["message_id"], m["timestamp"], t_rx, time.time(),
                  len(msg.payload), event)
    else:
        log.write(m.get("device_id"), m.get("message_id"), m.get("timestamp"), t_rx,
                  None, len(msg.payload), None)


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"cloud_{a.run_id}")
client.on_connect = on_connect
client.on_message = on_message
client.connect(a.broker, 1883)
try:
    run_until_stop(client, a.t_stop)
finally:
    log.close()
