"""
Muestra lo que publica el Edge a través del complemento MQTT de RabbitMQ.

Se suscribe a incendios/edge/# con el usuario del dashboard (solo lectura) y
escribe una línea por mensaje: el estado del detector y las estadísticas de 60 s.

Uso:
    python rabbitmq\\ver_edge.py               (RabbitMQ, puerto 1884)
    python rabbitmq\\ver_edge.py --puerto 1883 (Mosquitto, para comparar)
"""

import json
import sys
import time
from pathlib import Path

import paho.mqtt.client as mqtt

BROKER = "localhost"
PUERTO = int(sys.argv[sys.argv.index("--puerto") + 1]) if "--puerto" in sys.argv else 1884
ARCHIVO_USUARIOS = Path(__file__).resolve().parent.parent / "broker" / "usuarios_mqtt.json"
TOPICO = "incendios/edge/#"


def on_connect(cliente, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        print(f"El broker rechazó la conexión: {reason_code}", flush=True)
        return
    print(f"Conectado a {BROKER}:{PUERTO} como 'dashboard'; suscrito a {TOPICO}\n", flush=True)
    cliente.subscribe(TOPICO, qos=1)


ultimo = {"clave": None, "t": 0.0}


def on_message(cliente, userdata, msg):
    hora = time.strftime("%H:%M:%S")
    try:
        d = json.loads(msg.payload)
    except ValueError:
        print(f"{hora}  {msg.topic}  (no es JSON)", flush=True)
        return
    if msg.topic.endswith("/estado"):
        # El Edge publica el estado con cada lectura (varias cada 5 s): se muestra
        # cuando cambia y, si no, una vez cada 5 s.
        clave = (d.get("estado"), d.get("puntos"), tuple(d.get("faltantes") or []))
        if clave == ultimo["clave"] and time.time() - ultimo["t"] < 5:
            return
        ultimo["clave"], ultimo["t"] = clave, time.time()
        faltan = f"  faltan: {', '.join(d['faltantes'])}" if d.get("faltantes") else ""
        print(f"{hora}  {msg.topic:<28} {d.get('estado', '?').upper():<10} {d.get('puntos')} pts  "
              f"luz {d.get('luz_pct')} %  temp {d.get('temp_c')} °C  humedad {d.get('humedad_pct')} %  "
              f"humo {d.get('humo_aumento_pct')} %{faltan}", flush=True)
    elif msg.topic.endswith("/kpi_humo") or msg.topic.endswith("/kpi_temperatura"):
        # Los KPI se publican cada 5 s; se muestran una vez cada 15 s para no llenar la pantalla.
        clave_kpi = msg.topic
        if time.time() - ultimo.get(clave_kpi, 0) < 15:
            return
        ultimo[clave_kpi] = time.time()
        if msg.topic.endswith("/kpi_humo"):
            valor = f"E = {d['valor_pct']} % ({d['rango']})" if d.get("situacion") == "ok" else d.get("situacion")
            print(f"{hora}  {msg.topic:<28} KPI humo   {valor}  H {d.get('h_promedio_adc')}  "
                  f"L {d.get('l_linea_base_adc')}", flush=True)
        else:
            valor = (f"K = {d['valor_c_min']:+.2f} °C/min" if d.get("situacion") == "ok"
                     else d.get("situacion"))
            print(f"{hora}  {msg.topic:<28} KPI temp   {valor}  ({len(d.get('muestras') or [])} muestras)",
                  flush=True)
    else:
        print(f"{hora}  {msg.topic:<28} luz prom {d.get('luz_promedio_pct')} %  "
              f"temp máx {d.get('temperatura_maxima_c')} °C  humo máx {d.get('humo_maximo_adc')} ADC", flush=True)


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    with open(ARCHIVO_USUARIOS, encoding="utf-8") as f:
        contrasena = json.load(f)["usuarios"]["dashboard"]
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="visor_edge_rabbitmq")
    c.username_pw_set("dashboard", contrasena)
    c.on_connect, c.on_message = on_connect, on_message
    try:
        c.connect(BROKER, PUERTO, 15)
    except OSError as e:
        sys.exit(f"No se pudo abrir {BROKER}:{PUERTO} ({e}). ¿Está habilitado el complemento rabbitmq_mqtt?")
    try:
        c.loop_forever()
    except KeyboardInterrupt:
        c.disconnect()


if __name__ == "__main__":
    main()
