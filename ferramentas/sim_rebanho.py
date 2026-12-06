"""BoviTrace herd simulator: N virtual trackers speaking the firmware v4 protocol.

Each virtual tracker publishes, like a real board:
  rastreador/<id>/info    (retained)  {"id","model","fw"}
  rastreador/<id>/status  (retained)  {"online":true|false,...}
  rastreador/<id>/pos                 {"lat":..,"lng":..}
so the app shows them exactly like real boards (map, herd list, alerts).

Usage (broker credentials come from a secrets.h with MQTT_SERVER/MQTT_USER/MQTT_PASSWORD):
  python sim_rebanho.py --secrets ../dispositivo/rastreador/secrets.h --count 20
  python sim_rebanho.py --secrets ... --count 20 --leave 2 --offline 1 --duration 600
  python sim_rebanho.py --secrets ... --count 20 --clean      # removes the retained messages

Options:
  --center LAT,LNG   herd center (default: -7.5806470,-35.0514603)
  --spread M         initial spread around the center, meters (default 250)
  --interval S       seconds between positions of each animal (default 5)
  --leave K          K animals walk away from the center (to test "left the area")
  --offline K        K animals go silent halfway through (status offline)
  --duration S       stop after S seconds (default: until Ctrl+C)
Requires: pip install paho-mqtt truststore
"""
import argparse
import json
import math
import random
import re
import ssl
import time
import uuid

import paho.mqtt.client as mqtt
import truststore

ROOT = 'rastreador'
EARTH = 6371000.0


def offset(lat, lng, north_m, east_m):
    return (lat + math.degrees(north_m / EARTH),
            lng + math.degrees(east_m / (EARTH * math.cos(math.radians(lat)))))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--secrets', required=True)
    ap.add_argument('--count', type=int, default=10)
    ap.add_argument('--center', default='-7.5806470,-35.0514603')
    ap.add_argument('--spread', type=float, default=250)
    ap.add_argument('--interval', type=float, default=5)
    ap.add_argument('--leave', type=int, default=0)
    ap.add_argument('--offline', type=int, default=0)
    ap.add_argument('--duration', type=float, default=0)
    ap.add_argument('--clean', action='store_true')
    a = ap.parse_args()

    text = open(a.secrets, encoding='utf-8').read()
    get = lambda n: re.search(r'#define\s+' + n + r'\s+"([^"]*)"', text).group(1)
    ids = [f'5100000000{i:02x}' for i in range(1, a.count + 1)]

    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f'sim-rebanho-{uuid.uuid4().hex[:6]}')
    c.username_pw_set(get('MQTT_USER'), get('MQTT_PASSWORD'))
    c.tls_set_context(truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
    c.connect(get('MQTT_SERVER'), 8883, keepalive=30)
    c.loop_start()

    if a.clean:
        for d in ids:
            for ch in ('info', 'status', 'config', 'setup'):
                c.publish(f'{ROOT}/{d}/{ch}', b'', qos=1, retain=True)
        time.sleep(2)
        print(f'retained messages of {len(ids)} simulated trackers removed')
        c.loop_stop(); c.disconnect()
        return

    lat0, lng0 = (float(x) for x in a.center.split(','))
    rnd = random.Random(42)
    herd = {}
    for i, d in enumerate(ids):
        r = a.spread * math.sqrt(rnd.random()); ang = rnd.random() * 2 * math.pi
        lat, lng = offset(lat0, lng0, r * math.cos(ang), r * math.sin(ang))
        herd[d] = {'lat': lat, 'lng': lng, 'leaver': i < a.leave, 'goes_offline': a.leave <= i < a.leave + a.offline,
                   'online': True}
        c.publish(f'{ROOT}/{d}/info', json.dumps({'id': d, 'model': 'Simulador BoviTrace', 'fw': '4.0.0-sim'}), 1, True)
        c.publish(f'{ROOT}/{d}/status', json.dumps({'online': True, 'id': d, 'net': 'SIM', 'fw': '4.0.0-sim'}), 1, True)
    print(f'{len(ids)} simulated trackers online around {lat0},{lng0} (Ctrl+C to stop)')

    start = time.time()
    try:
        while not a.duration or time.time() - start < a.duration:
            half = a.duration and time.time() - start > a.duration / 2
            for d, s in herd.items():
                if s['goes_offline'] and half and s['online']:
                    s['online'] = False
                    c.publish(f'{ROOT}/{d}/status', json.dumps({'online': False, 'id': d}), 1, True)
                    print(f'{d} went offline')
                if not s['online']:
                    continue
                if s['leaver']:  # walks straight away from the center, ~40 m per step
                    n, e = s['lat'] - lat0, s['lng'] - lng0
                    norm = math.hypot(n, e) or 1
                    s['lat'], s['lng'] = offset(s['lat'], s['lng'], 40 * n / norm * 1e5 / 1e5 * 1, 0) if False else \
                        offset(s['lat'], s['lng'], 40 * (n / norm), 40 * (e / norm))
                else:  # grazing: small random steps
                    s['lat'], s['lng'] = offset(s['lat'], s['lng'], rnd.uniform(-8, 8), rnd.uniform(-8, 8))
                c.publish(f'{ROOT}/{d}/pos', json.dumps({'lat': round(s['lat'], 7), 'lng': round(s['lng'], 7)}), 0)
            time.sleep(a.interval)
    except KeyboardInterrupt:
        pass
    for d in ids:  # leave them offline (retained) when the simulation stops
        c.publish(f'{ROOT}/{d}/status', json.dumps({'online': False, 'id': d}), 1, True)
    time.sleep(1)
    c.loop_stop(); c.disconnect()
    print('simulation stopped (trackers marked offline; use --clean to remove them)')


if __name__ == '__main__':
    main()
