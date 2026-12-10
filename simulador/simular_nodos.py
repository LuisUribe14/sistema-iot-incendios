"""
Simulador del ESP32-1 (temperatura) y el ESP32-2 (humo) para probar el Edge y
el dashboard sin los nodos físicos. Publica en los mismos tópicos, con el mismo
formato y con los mismos usuarios del broker que los ESP32 reales, así que no
debe correr al mismo tiempo que el nodo que reemplaza.

Uso:
    python simulador\\simular_nodos.py            (una lectura cada 5 s, unos 5 min)
    python simulador\\simular_nodos.py --rapido   (una lectura cada 2 s, unos 4 min)
    python simulador\\simular_nodos.py --luz      (también simula al ESP32-3 si no está conectado)

Escenario:
  1. El MQ-2 se calienta (calentando: true) y luego el Edge fija su línea base.
  2. Cocina normal: ~26 °C y humo en la línea base.
  3. Pan quemado: humo leve (+45 %) sin calor → PREALARMA.
  4. Vuelve a normal.
  5. Incendio: humo denso (+120 %) y la temperatura sube rápido hasta ~62 °C → ALARMA.
     Con --luz, la flama también sube la iluminación al 100 %.
  6. Se apaga: todo regresa a la normalidad y los nodos se desconectan.
"""

import json
import random
import sys
import time
from pathlib import Path

import paho.mqtt.client as mqtt

BROKER = "localhost"
ARCHIVO_USUARIOS = Path(__file__).resolve().parent.parent / "broker" / "usuarios_mqtt.json"
# Cada nodo simulado entra con el usuario del ESP32 que reemplaza.
USUARIO_DE_NODO = {"esp32_1": "esp32_temperatura", "esp32_2": "esp32_humo", "esp32_3": "esp32_luz"}
PERIODO_S = 2 if "--rapido" in sys.argv else 5
CALENTAMIENTO_S = 10 if "--rapido" in sys.argv else 30
BASE_HUMO = 1400               # cuentas ADC del MQ-2 en aire limpio (ejemplo)


def cliente_nodo(nodo):
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=nodo)
    usuario = USUARIO_DE_NODO[nodo]
    with open(ARCHIVO_USUARIOS, encoding="utf-8") as f:
        c.username_pw_set(usuario, json.load(f)["usuarios"][usuario])
    c.will_set(f"incendios/conexion/{nodo}", json.dumps({"nodo": nodo, "conexion": "offline"}),
               qos=1, retain=True)
    c.connect(BROKER, 1883, 15)
    c.loop_start()
    c.publish(f"incendios/conexion/{nodo}", json.dumps({"nodo": nodo, "conexion": "online"}),
              qos=1, retain=True)
    return c


def publicar(c, topico, dispositivo, valor, unidad, secuencia, **extra):
    datos = {"dispositivo": dispositivo, "valor": valor, "unidad": unidad,
             "secuencia": secuencia, "ts": int(time.time()), "diferido": False, **extra}
    c.publish(topico, json.dumps(datos), qos=1).wait_for_publish()


def main():
    temp = cliente_nodo("esp32_1")
    humo = cliente_nodo("esp32_2")
    luz = cliente_nodo("esp32_3") if "--luz" in sys.argv else None
    # Duración de cada fase en lecturas.
    n = lambda segundos: max(1, round(segundos / PERIODO_S))
    fases = [
        ("calentamiento del MQ-2", n(CALENTAMIENTO_S)),
        ("línea base del humo", 13),
        ("cocina normal", n(30)),
        ("pan quemado (humo leve)", n(30)),
        ("cocina normal", n(20)),
        ("incendio (humo denso y calor)", n(40)),
        ("se apaga, regreso a normal", n(90)),
    ]

    seq = 0
    t_c = 26.0
    for nombre, lecturas in fases:
        print(f"--- {nombre} ({lecturas} lecturas)", flush=True)
        for i in range(lecturas):
            seq += 1
            if nombre.startswith("incendio"):
                t_c = min(62.0, t_c + 0.9 * PERIODO_S)      # ~54 °C/min hasta 62 °C
                adc = BASE_HUMO * 2.2 + random.uniform(-40, 40)
            elif nombre.startswith("pan quemado"):
                t_c = 26.0 + random.uniform(-0.2, 0.3)
                adc = BASE_HUMO * 1.45 + random.uniform(-30, 30)
            elif nombre.startswith("se apaga"):
                t_c = max(26.0, t_c - 0.5 * PERIODO_S)      # se enfría ~30 °C/min
                adc = BASE_HUMO + random.uniform(-25, 25)
            else:
                t_c = 26.0 + random.uniform(-0.2, 0.2)
                adc = BASE_HUMO + random.uniform(-25, 25)

            publicar(temp, "incendios/cocina/temperatura", "esp32_1", round(t_c, 1), "celsius", seq)
            publicar(humo, "incendios/cocina/humo", "esp32_2", int(adc), "adc", seq,
                     calentando=nombre.startswith("calentamiento"))
            linea = f"  #{seq:<3} {t_c:5.1f} °C   humo {int(adc)} ADC"
            if luz:
                # Luz de cocina ~67 %; la flama del incendio la lleva al 100 %.
                adc_luz = 4095 if nombre.startswith("incendio") and i >= 3 else random.randint(2700, 2820)
                publicar(luz, "incendios/cocina/luz", "esp32_3", adc_luz, "adc", seq)
                linea += f"   luz {adc_luz} ADC"
            print(linea, flush=True)
            time.sleep(PERIODO_S)

    nodos = [(temp, "esp32_1"), (humo, "esp32_2")] + ([(luz, "esp32_3")] if luz else [])
    for c, nodo in nodos:
        c.publish(f"incendios/conexion/{nodo}", json.dumps({"nodo": nodo, "conexion": "offline"}),
                  qos=1, retain=True).wait_for_publish()
        c.loop_stop()
        c.disconnect()
    print("--- fin de la simulación", flush=True)


if __name__ == "__main__":
    main()
