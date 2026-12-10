"""
Simulador interactivo de los nodos que no estén conectados: ESP32-1 (temperatura
y humedad del DHT11), ESP32-2 (humo) y ESP32-3 (luz).

Publica una lectura cada 5 s con los mismos tópicos, formato y usuarios del
broker que los ESP32 reales, y tú eliges en todo momento qué está pasando en la
cocina escribiendo un número y Enter. Solo se conecta como los nodos que
simula, así que puede convivir con las placas reales de los demás.

Uso:
    python simulador\\simular_temp_humo.py                          (temperatura y humo; la LDR es real)
    python simulador\\simular_temp_humo.py --simular humo           (solo humo; LDR y NTC reales)
    python simulador\\simular_temp_humo.py --simular luz            (solo luz; NTC y MQ-2 reales)
    python simulador\\simular_temp_humo.py --simular humo,luz       (humo y luz; solo el NTC es real)
    python simulador\\simular_temp_humo.py --simular temperatura,luz   (temperatura y luz; solo el MQ-2 es real)
    python simulador\\simular_temp_humo.py --simular temperatura,humo,luz   (los tres, sin placas)
    Agrega --sin-calentamiento para que el MQ-2 simulado arranque listo.
    Publica en RabbitMQ (complemento MQTT, puerto 1884); agrega --puerto 1883 para usar Mosquitto.

InfluxDB Cloud: igual que las placas reales, cada 10 s escribe la última lectura de los
nodos simulados en la medición detector_incendios (tags device=ESP32-1/ESP32-2/ESP32-3,
SSID=simulador, zona=cocina), con los datos de influxdb\\cloud_config.json. Así el
historial del dashboard y el Data Explorer también muestran lo simulado. Agrega
--sin-influx para no escribir en la nube. Si no hay internet, MQTT sigue igual.

Antes de empezar revisa qué nodos están en línea y no simula uno que ya esté
conectado (una placa real u otro simulador), porque los dos se echarían del broker.

Escenarios (cada uno solo cambia las señales que se simulan):
    1  Normal          26 °C, humo en la línea base y luz de cocina (~67 %); tras un incendio se enfría poco a poco
    2  Pan quemado     humo leve (+45 %) sin calor                  → prealarma
    3  Calor rápido    sube ~12 °C/min hasta 45 °C, sin humo       → prealarma
    4  Humo denso      humo +120 % sin calor                        → alarma
    5  Incendio        humo denso, calor de ~54 °C/min hasta 62 °C y la flama sube la luz al 100 % → alarma
    6  Luz anómala     la luz salta al 100 % (como una linterna o una flama) → prealarma
    p  Pausar / reanudar el envío (a los 15 s el Edge marca las señales como faltantes)
    q  Salir (los nodos simulados se anuncian offline)
"""

import json
import random
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import paho.mqtt.client as mqtt

BROKER = "localhost"
PUERTO = int(sys.argv[sys.argv.index("--puerto") + 1]) if "--puerto" in sys.argv else 1884   # 1883 = Mosquitto
ARCHIVO_USUARIOS = Path(__file__).resolve().parent.parent / "broker" / "usuarios_mqtt.json"
PERIODO_S = 5
LECTURAS_CALENTAMIENTO = 0 if "--sin-calentamiento" in sys.argv else 3   # 15 s con calentando: true

TEMP_AMBIENTE_C = 26.0
BASE_HUMO = 1400               # cuentas ADC del MQ-2 en aire limpio (ejemplo)
ENFRIAMIENTO_C = 2.5           # °C que baja por lectura al volver a normal (30 °C/min)
LUZ_COCINA_ADC = 2760          # ~67 % de iluminación relativa
LUZ_FLAMA_ADC = 4095           # 100 %
HUMEDAD_AMBIENTE_PCT = 45      # humedad relativa de la cocina (DHT11 del ESP32-1)
HUMEDAD_MINIMA_PCT = 15
TOPICO_HUMEDAD = "incendios/cocina/humedad"

# Señal → (nodo, usuario del broker, tópico)
NODOS = {
    "temperatura": ("esp32_1", "esp32_temperatura", "incendios/cocina/temperatura"),
    "humo": ("esp32_2", "esp32_humo", "incendios/cocina/humo"),
    "luz": ("esp32_3", "esp32_luz", "incendios/cocina/luz"),
}

# Cada escenario: (nombre, °C que sube por lectura, tope de °C, humo como múltiplo de la base, luz en ADC)
ESCENARIOS = {
    "1": ("normal", 0.0, TEMP_AMBIENTE_C, 1.0, LUZ_COCINA_ADC),
    "2": ("pan quemado", 0.0, TEMP_AMBIENTE_C, 1.45, LUZ_COCINA_ADC),
    "3": ("calor rápido", 1.0, 45.0, 1.0, LUZ_COCINA_ADC),
    "4": ("humo denso", 0.0, TEMP_AMBIENTE_C, 2.2, LUZ_COCINA_ADC),
    "5": ("incendio", 4.5, 62.0, 2.2, LUZ_FLAMA_ADC),
    "6": ("luz anómala", 0.0, TEMP_AMBIENTE_C, 1.0, LUZ_FLAMA_ADC),
}
# Qué escenarios cambian algo según la señal simulada (para el menú).
AFECTA = {"temperatura": {"3", "5"}, "humo": {"2", "4", "5"}, "luz": {"5", "6"}}

# InfluxDB Cloud (como los ESP32 reales): señal → (device, campos que escribe la placa)
ARCHIVO_INFLUX = Path(__file__).resolve().parent.parent / "influxdb" / "cloud_config.json"
PERIODO_INFLUX_S = 10
DEVICE_INFLUX = {"temperatura": "ESP32-1", "humo": "ESP32-2", "luz": "ESP32-3"}
ultimas = {}                   # señal → {campo: valor} de la última lectura publicada

lock = threading.Lock()
escenario = "1"
pausado = False
salir = threading.Event()


def senales_a_simular():
    """Lee --simular a,b,c; por omisión temperatura y humo (la LDR es la real)."""
    if "--simular" not in sys.argv:
        return ["temperatura", "humo"]
    i = sys.argv.index("--simular")
    lista = sys.argv[i + 1].split(",") if i + 1 < len(sys.argv) else []
    desconocidas = [s for s in lista if s not in NODOS]
    if not lista or desconocidas:
        sys.exit("Uso: --simular con una o más de temperatura,humo,luz separadas por comas "
                 "(por ejemplo --simular humo)")
    return [s for s in NODOS if s in lista]


def nodos_en_linea(contrasenas):
    """Nodos que el broker tiene como online, según los retenidos de incendios/conexion/<nodo>.

    Se consulta con el usuario del dashboard, que es el que puede leer esos tópicos. Se
    suscribe a cada tópico exacto porque RabbitMQ no entrega retenidos a un comodín (+).
    """
    en_linea = set()
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="simulador_consulta")
    c.username_pw_set("dashboard", contrasenas["dashboard"])

    def on_message(cl, ud, msg):
        try:
            if json.loads(msg.payload).get("conexion") == "online":
                en_linea.add(msg.topic.rsplit("/", 1)[1])
        except (ValueError, AttributeError):
            pass

    c.on_message = on_message
    c.on_connect = lambda cl, ud, flags, rc, props: cl.subscribe(
        [(f"incendios/conexion/{nodo}", 1) for nodo, _, _ in NODOS.values()])
    try:
        c.connect(BROKER, PUERTO, 15)
    except OSError as e:
        sys.exit(f"No se pudo abrir {BROKER}:{PUERTO} ({e}). ¿Está habilitado el complemento MQTT "
                 f"de RabbitMQ (o Mosquitto, si usas --puerto 1883)?")
    c.loop_start()
    time.sleep(1.5)                   # los retenidos llegan justo después de suscribirse
    c.loop_stop()
    c.disconnect()
    return en_linea


def cliente_nodo(nodo, usuario, contrasenas):
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=nodo)
    c.username_pw_set(usuario, contrasenas[usuario])
    c.will_set(f"incendios/conexion/{nodo}", json.dumps({"nodo": nodo, "conexion": "offline"}),
               qos=1, retain=True)
    c.on_connect = lambda cl, ud, flags, rc, props: (
        print(f"# {nodo}: el broker rechazó la conexión ({rc})", flush=True) if rc.is_failure else
        cl.publish(f"incendios/conexion/{nodo}", json.dumps({"nodo": nodo, "conexion": "online"}),
                   qos=1, retain=True))
    try:
        c.connect(BROKER, PUERTO, 15)
    except OSError as e:
        sys.exit(f"No se pudo abrir {BROKER}:{PUERTO} ({e}). ¿Está habilitado el complemento MQTT "
                 f"de RabbitMQ (o Mosquitto, si usas --puerto 1883)?")
    c.loop_start()
    return c


def publicar(c, topico, dispositivo, valor, unidad, secuencia, **extra):
    datos = {"dispositivo": dispositivo, "valor": valor, "unidad": unidad,
             "secuencia": secuencia, "ts": int(time.time()), "diferido": False, **extra}
    c.publish(topico, json.dumps(datos), qos=1)


def enviar(clientes):
    """Publica una lectura de cada nodo simulado cada PERIODO_S según el escenario elegido."""
    seq = 0
    t_c = TEMP_AMBIENTE_C
    factor_humo = 1.0
    while not salir.is_set():
        inicio = time.time()
        with lock:
            clave, en_pausa = escenario, pausado
        if not en_pausa:
            seq += 1
            nombre, subida, tope, humo_objetivo, luz_adc = ESCENARIOS[clave]
            if subida > 0:
                t_c = min(tope, t_c + subida)
            else:
                t_c = max(TEMP_AMBIENTE_C, t_c - ENFRIAMIENTO_C)   # se enfría poco a poco
            # El humo cambia en unas pocas lecturas, no de golpe; la luz sí cambia al instante.
            factor_humo += (humo_objetivo - factor_humo) * 0.6
            linea = f"  #{seq:<4} {nombre:<13}"

            if "temperatura" in clientes:
                nodo, _, topico = NODOS["temperatura"]
                temp_c = round(t_c + random.uniform(-0.2, 0.2), 1)
                publicar(clientes["temperatura"], topico, nodo, temp_c, "celsius", seq)
                # El ESP32-1 lleva un DHT11: también manda humedad, que baja cuando el aire se calienta.
                hr = round(max(HUMEDAD_MINIMA_PCT, HUMEDAD_AMBIENTE_PCT - (t_c - TEMP_AMBIENTE_C) * 0.8)
                           + random.uniform(-1, 1))
                publicar(clientes["temperatura"], TOPICO_HUMEDAD, nodo, hr, "porcentaje_hr", seq)
                linea += f"  {temp_c:5.1f} °C  {hr:3d} % HR"
                with lock:
                    ultimas["temperatura"] = {"temperatura": float(temp_c), "humedad": float(hr)}
            if "humo" in clientes:
                nodo, _, topico = NODOS["humo"]
                adc = int(BASE_HUMO * factor_humo + random.uniform(-25, 25))
                calentando = seq <= LECTURAS_CALENTAMIENTO
                publicar(clientes["humo"], topico, nodo, adc, "adc", seq, calentando=calentando)
                linea += f"   humo {adc:4d} ADC" + ("  (MQ-2 calentando)" if calentando else "")
                with lock:
                    ultimas["humo"] = {"humo_adc": int(adc)}
            if "luz" in clientes:
                nodo, _, topico = NODOS["luz"]
                adc_luz = luz_adc if luz_adc == LUZ_FLAMA_ADC else luz_adc + random.randint(-60, 60)
                publicar(clientes["luz"], topico, nodo, adc_luz, "adc", seq)
                linea += f"   luz {adc_luz:4d} ADC ({adc_luz / 4095 * 100:.0f} %)"
                with lock:
                    ultimas["luz"] = {"luz": adc_luz / 4095 * 100.0, "luz_adc": int(adc_luz)}
            print(linea, flush=True)
        salir.wait(max(0.0, PERIODO_S - (time.time() - inicio)))


def config_influx():
    """Datos de InfluxDB Cloud, o None si se pidió --sin-influx o falta la configuración."""
    if "--sin-influx" in sys.argv:
        return None
    try:
        cfg = json.loads(ARCHIVO_INFLUX.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        print("# InfluxDB: no encontré influxdb\\cloud_config.json; solo publico por MQTT.", flush=True)
        return None
    if not all(cfg.get(k) for k in ("INFLUXDB_URL", "INFLUXDB_ORG", "INFLUXDB_BUCKET", "INFLUXDB_TOKEN")):
        print("# InfluxDB: cloud_config.json incompleto; solo publico por MQTT.", flush=True)
        return None
    return cfg


def valor_lp(v):
    """Mismo tipo que la biblioteca de Arduino: entero con 'i', decimal como float."""
    return f"{v}i" if isinstance(v, int) else repr(float(v))


def escribir_influx(cfg):
    """Cada 10 s escribe en InfluxDB Cloud la última lectura de cada nodo simulado."""
    url = (cfg["INFLUXDB_URL"].rstrip("/") + "/api/v2/write?" + urllib.parse.urlencode(
        {"org": cfg.get("org_id") or cfg["INFLUXDB_ORG"], "bucket": cfg["INFLUXDB_BUCKET"],
         "precision": "s"}))
    cabeceras = {"Authorization": "Token " + cfg["INFLUXDB_TOKEN"],
                 "Content-Type": "text/plain; charset=utf-8"}
    ultimo_error = None
    while not salir.wait(PERIODO_INFLUX_S):
        with lock:
            en_pausa, datos = pausado, {s: dict(c) for s, c in ultimas.items()}
        if en_pausa or not datos:
            continue
        ts = int(time.time())
        lineas = [f"detector_incendios,device={DEVICE_INFLUX[s]},SSID=simulador,zona=cocina "
                  + ",".join(f"{k}={valor_lp(v)}" for k, v in campos.items()) + f" {ts}"
                  for s, campos in datos.items()]
        try:
            req = urllib.request.Request(url, data="\n".join(lineas).encode(), headers=cabeceras,
                                         method="POST")
            with urllib.request.urlopen(req, timeout=8):
                pass
            if ultimo_error:
                print("# InfluxDB: escritura recuperada", flush=True)
            ultimo_error = None
        except (urllib.error.URLError, OSError) as e:
            texto = getattr(e, "code", None) or getattr(e, "reason", e)
            if str(texto) != ultimo_error:     # avisa una vez por tipo de error, sin llenar la pantalla
                print(f"# InfluxDB: no se pudo escribir ({texto}); MQTT sigue igual", flush=True)
            ultimo_error = str(texto)


def menu(senales):
    utiles = set().union(*(AFECTA[s] for s in senales)) | {"1"}
    opciones = " · ".join(f"{k} {ESCENARIOS[k][0]}" for k in ESCENARIOS if k in utiles)
    print(f"\nEscenario:  {opciones}   ·   p pausar/reanudar · q salir", flush=True)


def main():
    global escenario, pausado
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    senales = senales_a_simular()
    with open(ARCHIVO_USUARIOS, encoding="utf-8") as f:
        contrasenas = json.load(f)["usuarios"]
    # Dos clientes con el mismo client ID se echan uno al otro del broker y el Edge
    # mezclaría lecturas reales y simuladas: no se simula un nodo que ya está en línea.
    ocupados = [s for s in senales if NODOS[s][0] in nodos_en_linea(contrasenas)]
    if ocupados and "--forzar" not in sys.argv:
        nombres = ", ".join(f"{NODOS[s][0]} ({s})" for s in ocupados)
        sys.exit(f"Ya está en línea {nombres}: una placa real u otro simulador. Quita esa señal de "
                 f"--simular (por ejemplo --simular humo) o desconecta ese nodo. Si estás seguro de "
                 f"que no hay nada conectado, agrega --forzar.")
    # Solo se conecta como los nodos que simula, para no chocar con una placa real.
    clientes = {s: cliente_nodo(NODOS[s][0], NODOS[s][1], contrasenas) for s in senales}

    print(f"Simulando {', '.join(f'{NODOS[s][0]} ({s})' for s in senales)}; "
          f"una lectura cada {PERIODO_S} s.")
    if "humo" in clientes and LECTURAS_CALENTAMIENTO:
        print(f"El MQ-2 se calienta {LECTURAS_CALENTAMIENTO * PERIODO_S} s y luego el Edge fija la "
              f"línea base en 60 s: espera a ver 'humo: línea base fijada' antes de simular humo.")
    hilo = threading.Thread(target=enviar, args=(clientes,), daemon=True)
    hilo.start()
    cfg_influx = config_influx()
    if cfg_influx:
        threading.Thread(target=escribir_influx, args=(cfg_influx,), daemon=True).start()
        print(f"InfluxDB Cloud: cada {PERIODO_INFLUX_S} s escribo los nodos simulados en el bucket "
              f"{cfg_influx['INFLUXDB_BUCKET']} (detector_incendios, SSID=simulador).")
    menu(senales)

    try:
        while True:
            opcion = sys.stdin.readline()
            if not opcion:            # fin de la entrada (Ctrl+Z o tubería cerrada)
                break
            opcion = opcion.strip().lower()
            if opcion == "q":
                break
            with lock:
                if opcion in ESCENARIOS:
                    escenario = opcion
                    print(f"→ escenario: {ESCENARIOS[opcion][0]}", flush=True)
                elif opcion == "p":
                    pausado = not pausado
                    print("→ envío en pausa" if pausado else "→ envío reanudado", flush=True)
                elif opcion:
                    menu(senales)
    except KeyboardInterrupt:
        pass
    finally:
        salir.set()
        hilo.join(timeout=PERIODO_S + 1)
        for s, c in clientes.items():
            nodo = NODOS[s][0]
            try:
                c.publish(f"incendios/conexion/{nodo}", json.dumps({"nodo": nodo, "conexion": "offline"}),
                          qos=1, retain=True).wait_for_publish(timeout=2)
            except RuntimeError:
                pass                  # ya estaba desconectado: el broker publica su LWT
            c.loop_stop()
            c.disconnect()
        print("Nodos simulados desconectados.")


if __name__ == "__main__":
    main()
