"""MOCK du simulateur d'appareils (membre 1) : N appareils, 1 message/s chacun."""

import json
import random
import time

import paho.mqtt.client as mqtt

from mock_common import MessageLog, parse_args, stop_on_sigterm

a = parse_args()
stop_on_sigterm()
rng = random.Random(a.seed)                    # même seed -> mêmes mesures
log = MessageLog(a, "devices")
client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"devices_{a.run_id}")
client.connect(a.broker, 1883)
client.loop_start()

ids = [f"dev_{i:03d}" for i in range(1, a.devices + 1)]
offsets = {d: rng.random() for d in ids}       # appareils décalés dans la seconde
seq = 0
try:
    while time.time() < a.t0:
        time.sleep(0.01)
    while a.t0 + seq < a.t_end:
        tick = a.t0 + seq                      # exactement 1 message/s/appareil
        for d in sorted(ids, key=offsets.get):
            target = tick + offsets[d]
            while time.time() < target:
                time.sleep(0.001)
            now = time.time()
            msg = {"device_id": d, "message_id": f"{d}-{seq:06d}", "seq": seq,
                   "timestamp": now, "temperature": round(rng.gauss(25, 3), 2),
                   "humidity": round(rng.uniform(40, 70), 2)}
            payload = json.dumps(msg)
            client.publish(f"iot/devices/{d}/telemetry", payload, qos=1)
            log.write(d, msg["message_id"], now, None, None, len(payload), None)
        seq += 1
except KeyboardInterrupt:
    pass
finally:
    client.loop_stop()
    log.close()