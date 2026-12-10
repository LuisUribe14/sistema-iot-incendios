"""
Revisión rápida antes de la presentación: dice qué parte del sistema está lista y qué falta.

Uso (en la carpeta proyecto-incendiosVersionFinal):
    python verificar_sistema.py

Revisa, sin cambiar nada:
  1. RabbitMQ: complemento MQTT en 1884 y panel en 15672.
  2. Quién está conectado al broker: Edge, dashboard y cada ESP32 o simulador.
  3. Node-RED: el tablero en http://localhost:1880/dashboard/cocina.
  4. InfluxDB Cloud: que el token responda y cuántos puntos escribió cada placa en 10 min.
  5. La IP de esta computadora contra la IP del broker de cada firmware (la placa de luz la busca sola).
"""

import json
import re
import socket
import subprocess
import sys
import urllib.parse
import urllib.request
from base64 import b64encode
from pathlib import Path

RAIZ = Path(__file__).resolve().parent
OK, FALTA, AVISO = "  [OK]   ", "  [FALTA]", "  [OJO]  "
NODOS = {"edge_incendios": "Edge", "dashboard_incendios": "Dashboard (Node-RED)",
         "esp32_1": "ESP32-1 temperatura/humedad", "esp32_2": "ESP32-2 humo",
         "esp32_3": "ESP32-3 luz"}
FIRMWARES = {"esp32_luz_humo_mqtt": "placa de luz (ESP32-3)",
             "esp32_1_temperatura_mqtt": "placa de temperatura (ESP32-1)"}


def puerto_abierto(puerto):
    try:
        with socket.create_connection(("localhost", puerto), timeout=2):
            return True
    except OSError:
        return False


def http(url, cabeceras=None, datos=None, timeout=8):
    req = urllib.request.Request(url, data=datos, headers=cabeceras or {})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def revisar_rabbit():
    print("\n1 · RabbitMQ")
    mqtt = puerto_abierto(1884)
    print((OK if mqtt else FALTA) + " complemento MQTT en el puerto 1884"
          + ("" if mqtt else "  → en RabbitMQ Command Prompt: rabbitmq-plugins enable rabbitmq_mqtt"))
    panel = puerto_abierto(15672)
    print((OK if panel else FALTA) + " panel de administración en http://localhost:15672")
    return panel


def revisar_conexiones():
    print("\n2 · Conectados al broker")
    try:
        auth = "Basic " + b64encode(b"guest:guest").decode()
        conexiones = json.loads(http("http://localhost:15672/api/connections", {"Authorization": auth}))
    except Exception as e:                       # noqa: BLE001 - solo es un diagnóstico
        print(AVISO + f" no pude leer las conexiones del panel ({e})")
        return
    clientes = {}
    for c in conexiones:
        cid = (c.get("client_properties") or {}).get("client_id") or c.get("name", "")
        clientes[cid] = c.get("peer_host", "")
    for cid, nombre in NODOS.items():
        if cid in clientes:
            origen = "esta PC" if clientes[cid] in ("127.0.0.1", "::1") else clientes[cid]
            print(OK + f" {nombre} ({cid}) desde {origen}")
        else:
            consejo = {"edge_incendios": "python edge\\edge_incendios.py --muestras-base 12",
                       "dashboard_incendios": "cd dashboard  y  npm start"}.get(
                cid, "enciende la placa o simúlala con simulador\\simular_temp_humo.py")
            print(FALTA + f" {nombre} ({cid})  → {consejo}")


def revisar_node_red():
    print("\n3 · Tablero")
    try:
        http("http://localhost:1880/dashboard/cocina", timeout=4)
        print(OK + " Node-RED responde: http://localhost:1880/dashboard/cocina")
    except Exception:                            # noqa: BLE001
        print(FALTA + " Node-RED no responde  → cd dashboard  y  npm start")


def revisar_influx():
    print("\n4 · InfluxDB Cloud")
    try:
        cfg = json.loads((RAIZ / "influxdb" / "cloud_config.json").read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        print(FALTA + " no encontré influxdb\\cloud_config.json")
        return
    token = cfg.get("token_lectura") or cfg.get("INFLUXDB_TOKEN")
    flux = (f'from(bucket:"{cfg["INFLUXDB_BUCKET"]}") |> range(start:-10m) '
            '|> filter(fn:(r)=>r._measurement=="detector_incendios") '
            '|> filter(fn:(r)=>r._field=="temperatura" or r._field=="luz" or r._field=="humo_adc") '
            '|> group(columns:["device","SSID"]) |> count()')
    url = cfg["INFLUXDB_URL"].rstrip("/") + "/api/v2/query?" + urllib.parse.urlencode(
        {"org": cfg.get("org_id") or cfg["INFLUXDB_ORG"]})
    try:
        csv = http(url, {"Authorization": "Token " + token, "Content-Type": "application/vnd.flux",
                         "Accept": "application/csv"}, flux.encode(), timeout=12)
    except Exception as e:                       # noqa: BLE001
        print(FALTA + f" no pude consultar InfluxDB Cloud ({e})  → ¿hay internet en esta PC?")
        return
    print(OK + f" InfluxDB Cloud responde · bucket {cfg['INFLUXDB_BUCKET']}")
    filas = [l.split(",") for l in csv.splitlines() if l.strip()]
    if not filas:
        print(AVISO + " ninguna placa ni simulador escribió en los últimos 10 min")
        return
    enc = filas[0]
    for f in filas[1:]:
        if f == enc or len(f) != len(enc):
            continue
        d = dict(zip(enc, f))
        origen = "simulador" if d.get("SSID") == "simulador" else f"red {d.get('SSID')}"
        print(OK + f" {d.get('device')}: {d.get('_value')} puntos en 10 min ({origen})")


def ips_locales():
    salida = subprocess.run(["ipconfig"], capture_output=True, text=True, errors="replace").stdout
    return set(re.findall(r"IPv4[^:]*:\s*([\d.]+)", salida))


def revisar_ips():
    print("\n5 · IP del broker en los firmwares")
    ips = ips_locales()
    print("        IPs de esta PC: " + (", ".join(sorted(ips)) or "ninguna"))
    for carpeta, nombre in FIRMWARES.items():
        ino = RAIZ / carpeta / f"{carpeta}.ino"
        try:
            codigo = ino.read_text(encoding="utf-8")
        except OSError:
            continue
        busca = re.search(r'BROKER_IP_PREFERIDA\s*=\s*"([\d.]+)"', codigo)
        if busca:
            print(OK + f" {nombre}: busca el broker sola en su red (prueba primero {busca.group(1)})")
            continue
        m = re.search(r'BROKER_URI\s*=\s*"mqtt://([\d.]+):(\d+)"', codigo)
        if not m:
            continue
        ip, puerto = m.groups()
        if ip in ips:
            print(OK + f" {nombre}: busca el broker en {ip}:{puerto}, que es esta PC")
        else:
            print(AVISO + f" {nombre}: busca el broker en {ip}:{puerto} y esta PC no tiene esa IP. "
                  "Esa placa no llegará: usa el plan de red de la guía o simúlala.")


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    print("Revisión del detector de incendios · versión final")
    if revisar_rabbit():
        revisar_conexiones()
    revisar_node_red()
    revisar_influx()
    revisar_ips()
    print()


if __name__ == "__main__":
    main()
