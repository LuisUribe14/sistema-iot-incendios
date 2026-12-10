"""
Procesamiento Edge · Detector temprano de incendios multisensor con ESP32
ITSON · Adquisición Automática de Datos · UCII

Se suscribe a las lecturas de los ESP32 (luz, temperatura, humo y humedad), valida cada
mensaje, descarta duplicados, detecta lecturas perdidas, calcula las métricas y los dos
KPI del proyecto, decide el estado por puntos, publica los resultados y registra todo en
un CSV.

KPI (definidos en la asignación 13):
    · Elevación de humo sobre la línea base:  E = (H − L) / L × 100
        H = promedio de las últimas 12 lecturas en vivo del MQ-2 (60 s)
        L = promedio de 60 lecturas (5 min) con la cocina sin humo, tras el calentamiento
      → incendios/edge/kpi_humo
    · Velocidad de aumento de temperatura:    K = 60 × Σ[(ti − t̄)(Ti − T̄)] / Σ[(ti − t̄)²]
        recta ajustada a las lecturas en vivo de los últimos 60 s (mín. 3 y 10 s de separación)
      → incendios/edge/kpi_temperatura
    · Subida de iluminación (extra del avance 3): S = I − Ī
        I = iluminación relativa actual (%), Ī = promedio de las lecturas de los 60 s anteriores
        anómala si S ≥ 25 puntos (subida brusca) o I ≥ 90 % (nivel alto); suma 1 punto
      → incendios/edge/kpi_luz

Uso:
    python edge_incendios.py                  (RabbitMQ con el complemento MQTT, puerto 1884)
    python edge_incendios.py --puerto 1883    (Mosquitto)
    python edge_incendios.py --muestras-base 12   (línea base de humo en 1 min, para pruebas)

Requiere paho-mqtt 2.x  (pip install paho-mqtt)
"""

import csv
import json
import math
import sys
import threading
import time
from collections import deque
from datetime import datetime
from pathlib import Path

import paho.mqtt.client as mqtt

from alertas_correo import crear_avisador

# ---------- Configuración ----------
def opcion(nombre, por_omision):
    """Valor que sigue a `nombre` en la línea de comandos, por ejemplo --puerto 1884."""
    if nombre in sys.argv and sys.argv.index(nombre) + 1 < len(sys.argv):
        return sys.argv[sys.argv.index(nombre) + 1]
    return por_omision


BROKER = opcion("--broker", "localhost")
PUERTO = int(opcion("--puerto", 1884))   # 1884 RabbitMQ (tercer avance) · 1883 Mosquitto
KEEPALIVE_S = 15
CLIENT_ID = "edge_incendios"
USUARIO_MQTT = "edge"        # su contraseña está en broker/usuarios_mqtt.json
ARCHIVO_USUARIOS = Path(__file__).resolve().parent.parent / "broker" / "usuarios_mqtt.json"

TOPICO_LECTURAS = "incendios/cocina/+"
# Tópicos exactos y no incendios/conexion/+: RabbitMQ no entrega los mensajes
# retenidos a suscripciones con comodín, y el "online" de cada nodo es retenido.
TOPICOS_CONEXIONES = [f"incendios/conexion/{n}" for n in ("esp32_1", "esp32_2", "esp32_3")]
TOPICO_ESTADO = "incendios/edge/estado"
TOPICO_ESTADISTICAS = "incendios/edge/estadisticas"
TOPICO_KPI_HUMO = "incendios/edge/kpi_humo"
TOPICO_KPI_TEMPERATURA = "incendios/edge/kpi_temperatura"
TOPICO_KPI_LUZ = "incendios/edge/kpi_luz"
TOPICO_CONEXION_EDGE = "incendios/conexion/edge"
KPI_CADA_S = 5               # además de con cada lectura, para que el KPI pase a "sin dato" solo

# Señales que cuentan para "datos completos": si alguna falta, el estado no
# puede ser "normal". La humedad del DHT11 (ESP32-1) es informativa: se registra
# y se muestra, pero no suma puntos ni cuenta para datos completos.
SENALES_ACTIVAS = {"luz", "temperatura", "humo"}
NODO_DE_SENAL = {"temperatura": "esp32_1", "humo": "esp32_2", "luz": "esp32_3", "humedad": "esp32_1"}

VENTANA_S = 60               # ventana de las estadísticas y de la velocidad de aumento
LIMITE_SIN_DATOS_S = 15      # tres periodos de 5 s sin lectura = dato faltante
ESTADISTICAS_CADA_S = 60     # publicación de incendios/edge/estadisticas
TS_MINIMO_VALIDO = 1_700_000_000
REINICIO_SI_BAJA = 50        # una secuencia 50 por debajo de la última = el nodo se reinició
ADC_MAX = 4095

# Luz (métricas 1 a 4)
UMBRAL_LUZ_ALTA_PCT = 90.0   # iluminación relativa que se considera anómala
SUBIDA_LUZ_PCT = 25.0        # subida brusca respecto al promedio de la ventana

# Temperatura (métricas 5 y 6): umbrales de detectores de calor comerciales
UMBRAL_TEMP_ALTA_C = 57.0    # suma 2 puntos
UMBRAL_TASA_C_MIN = 8.3      # suma 1 punto
NTC_R_FIJA = 10_000.0        # solo si el ESP32-1 manda cuentas ADC en vez de °C
NTC_R0 = 10_000.0
NTC_BETA = 3950.0
NTC_T0_K = 298.15

# Humo (métrica 7 y KPI de elevación): rangos de la asignación 13, por confirmar en pruebas
MUESTRAS_BASE_HUMO = int(opcion("--muestras-base", 60))  # L: 60 lecturas = 5 min sin humo
MUESTRAS_H_HUMO = 12         # H: últimas 12 lecturas en vivo = 60 s
UMBRAL_HUMO_LEVE_PCT = 30.0  # E de 30 % a menos de 100 %: humo leve, 1 punto
UMBRAL_HUMO_DENSO_PCT = 100.0  # E de 100 % o más: humo denso, 2 puntos

CARPETA_REGISTROS = Path(__file__).resolve().parent / "registros"
ARCHIVO_CSV = CARPETA_REGISTROS / "lecturas.csv"
COLUMNAS_CSV = [
    "recibido", "ts_origen", "ts_valido", "dispositivo", "senal", "secuencia",
    "valor", "unidad", "metrica", "unidad_metrica", "promedio_ventana", "variacion",
    "detalle", "condicion", "diferido", "puntos", "estado", "evento",
]


# ---------- Estado del Edge ----------
class Senal:
    """Lo que el Edge sabe de una señal (luz, temperatura, humo o humedad)."""

    def __init__(self, nombre):
        self.nombre = nombre
        self.ventana = deque()          # (ts, métrica) de los últimos VENTANA_S
        self.ventana_vivo = deque()     # igual, solo lecturas en vivo: base del KPI de temperatura
        self.ultimas_vivo = deque(maxlen=MUESTRAS_H_HUMO)   # humo: lecturas para H
        self.ultima_en_vivo = None      # hora de recepción de la última lectura en vivo
        self.ultimo_ts = None           # hora de origen de la última lectura en vivo
        self.metrica = None             # % de luz, °C o cuentas ADC de humo
        self.variacion = None           # luz: KPI S, puntos sobre el promedio de 60 s
        self.promedio_previo = None     # luz: Ī del KPI
        self.motivo_luz = "normal"      # luz: subida, nivel_alto, ambas o normal
        self.tasa = None                # temperatura: KPI K en °C/min
        self.aumento = None             # humo: KPI E, % sobre la línea base (sin recortar)
        self.h_promedio = None          # humo: H del KPI
        self.condicion = "normal"       # anomala, alta, rapida, leve, denso, calentando...
        self.puntos = 0
        self.ultima_secuencia = None
        self.vistas = deque(maxlen=1000)
        self.perdidas = 0
        self.duplicadas = 0
        self.base_humo = []             # lecturas para la línea base del MQ-2
        self.linea_base = None


lock = threading.Lock()
senales = {nombre: Senal(nombre) for nombre in NODO_DE_SENAL}
nodos_online = {}                       # nodo -> True/False según incendios/conexion/<nodo>
ultimo_estado = None
conectado_desde = None                  # hora de la última conexión al broker
avisador_correo = None                  # envío en segundo plano, configurado al iniciar


def ahora_txt(ts=None):
    return datetime.fromtimestamp(ts if ts is not None else time.time()).strftime("%Y-%m-%d %H:%M:%S")


def log(texto):
    print(f"{datetime.now():%H:%M:%S}  {texto}", flush=True)


def contrasena_mqtt(usuario):
    with open(ARCHIVO_USUARIOS, encoding="utf-8") as f:
        return json.load(f)["usuarios"][usuario]


def redondear(v, n=1):
    return round(v, n) if v is not None else None


# ---------- Métricas ----------
def recortar_ventana(senal, ahora):
    for ventana in (senal.ventana, senal.ventana_vivo):
        while ventana and ventana[0][0] < ahora - VENTANA_S:
            ventana.popleft()


def promedio(senal):
    if not senal.ventana:
        return None
    return sum(v for _, v in senal.ventana) / len(senal.ventana)


def pendiente_por_minuto(puntos):
    """KPI de temperatura: pendiente de la recta de mínimos cuadrados, en unidades por minuto.

    K = 60 × Σ[(ti − t̄)(Ti − T̄)] / Σ[(ti − t̄)²]
    Requiere al menos 3 muestras separadas por 10 s o más; si no, no se calcula (None).
    """
    puntos = sorted(puntos)
    if len(puntos) < 3 or puntos[-1][0] - puntos[0][0] < 10:
        return None
    tm = sum(t for t, _ in puntos) / len(puntos)
    vm = sum(v for _, v in puntos) / len(puntos)
    den = sum((t - tm) ** 2 for t, _ in puntos)
    if den == 0:
        return None
    return sum((t - tm) * (v - vm) for t, v in puntos) / den * 60


def elevacion_humo(h, l):
    """KPI de humo: E = (H − L) / L × 100. Sin línea base válida no se calcula (None)."""
    if h is None or not l:
        return None
    return (h - l) / l * 100


def rango_humo(e):
    """Rango del KPI de humo y sus puntos: <30 % sin humo, 30–<100 % leve, ≥100 % denso."""
    if e >= UMBRAL_HUMO_DENSO_PCT:
        return "denso", 2
    if e >= UMBRAL_HUMO_LEVE_PCT:
        return "leve", 1
    return "normal", 0


def subida_luz(i, promedio):
    """KPI de luz: S = I − Ī, puntos porcentuales sobre el promedio de los 60 s anteriores.

    Sin lecturas previas en la ventana no hay contra qué comparar (None).
    """
    if i is None or promedio is None:
        return None
    return i - promedio


def motivo_luz(i, s):
    """Por qué la luz es anómala y sus puntos: subida brusca (S ≥ 25), nivel alto (I ≥ 90 %) o ambas.

    Las dos causas juntas suman 1 punto, igual que una sola: es la misma señal.
    """
    subida = s is not None and s >= SUBIDA_LUZ_PCT
    alta = i is not None and i >= UMBRAL_LUZ_ALTA_PCT
    if subida and alta:
        return "ambas", 1
    if subida:
        return "subida", 1
    if alta:
        return "nivel_alto", 1
    return "normal", 0


def celsius_desde_adc(adc):
    """Ecuación Beta con el termistor del lado de GND en el divisor."""
    if adc <= 0 or adc >= ADC_MAX:
        return None
    r_ntc = NTC_R_FIJA * adc / (ADC_MAX - adc)
    inv_t = 1 / NTC_T0_K + math.log(r_ntc / NTC_R0) / NTC_BETA
    return 1 / inv_t - 273.15


def metrica_de(senal_nombre, datos):
    """Convierte el valor recibido a la métrica de la señal y su unidad."""
    valor, unidad = datos["valor"], datos.get("unidad", "")
    if senal_nombre == "luz":
        return max(0.0, min(100.0, valor / ADC_MAX * 100)), "%"
    if senal_nombre == "humedad":
        return (float(valor), "% HR") if unidad == "porcentaje_hr" and 0 <= valor <= 100 else (None, "% HR")
    if senal_nombre == "temperatura":
        return (valor if unidad == "celsius" else celsius_desde_adc(valor)), "°C"
    return float(valor), "adc"            # humo: cuentas ADC sin calibrar a ppm


def evaluar_senal(s, promedio_previo, calentando):
    """Calcula la condición y los puntos de una lectura en vivo."""
    if s.nombre == "luz":
        s.promedio_previo = promedio_previo
        s.variacion = subida_luz(s.metrica, promedio_previo)
        s.motivo_luz, s.puntos = motivo_luz(s.metrica, s.variacion)
        s.condicion = "anomala" if s.puntos else "normal"

    elif s.nombre == "temperatura":
        s.tasa = pendiente_por_minuto(s.ventana_vivo)
        s.puntos = 0
        condiciones = []
        if s.metrica is not None and s.metrica >= UMBRAL_TEMP_ALTA_C:
            s.puntos += 2
            condiciones.append("alta")
        if s.tasa is not None and s.tasa >= UMBRAL_TASA_C_MIN:
            s.puntos += 1
            condiciones.append("rapida")
        s.condicion = "+".join(condiciones) or "normal"

    elif s.nombre == "humedad":
        s.condicion, s.puntos = "informativa", 0

    else:  # humo
        s.puntos = 0
        if calentando:
            # Mientras el MQ-2 calienta no hay línea base ni KPI.
            s.condicion, s.aumento, s.h_promedio = "calentando", None, None
            s.base_humo.clear()
            s.ultimas_vivo.clear()
            s.linea_base = None
            return
        s.ultimas_vivo.append(s.metrica)
        s.h_promedio = sum(s.ultimas_vivo) / len(s.ultimas_vivo)
        if s.linea_base is None:
            s.base_humo.append(s.metrica)
            s.condicion = "calibrando"
            if len(s.base_humo) >= MUESTRAS_BASE_HUMO:
                s.linea_base = sum(s.base_humo) / len(s.base_humo)
                log(f"humo: línea base L fijada en {s.linea_base:.0f} ADC "
                    f"({len(s.base_humo)} lecturas)")
        if s.linea_base:
            s.aumento = elevacion_humo(s.h_promedio, s.linea_base)
            s.condicion, s.puntos = rango_humo(s.aumento)


def faltantes(ahora):
    lista = []
    for nombre in sorted(SENALES_ACTIVAS):
        s = senales[nombre]
        sin_datos = s.ultima_en_vivo is None or ahora - s.ultima_en_vivo > LIMITE_SIN_DATOS_S
        offline = nodos_online.get(NODO_DE_SENAL[nombre]) is False
        if sin_datos or offline:
            lista.append(nombre)
    return lista


def evaluar_estado(ahora):
    """Suma puntos con las señales vigentes; sin datos nunca se reporta 'normal'."""
    falt = faltantes(ahora)
    puntos_por_senal = {n: (senales[n].puntos if n not in falt else 0) for n in sorted(SENALES_ACTIVAS)}
    puntos = sum(puntos_por_senal.values())

    if puntos >= 2:
        estado = "alarma"
    elif puntos == 1:
        estado = "prealarma"
    elif falt:
        estado = "sin_datos"
    else:
        estado = "normal"

    luz, temp, humo = senales["luz"], senales["temperatura"], senales["humo"]
    return {
        "estado": estado,
        "puntos": puntos,
        "puntos_por_senal": puntos_por_senal,
        "datos_completos": not falt,
        "faltantes": falt,
        "ts": int(ahora),
        # Última lectura en vivo de cada señal, para los valores y gráficas del dashboard.
        "luz_pct": redondear(luz.metrica),
        "luz_variacion_pct": redondear(luz.variacion),
        "luz_anomala": luz.condicion == "anomala",
        "luz_ts": int(luz.ultimo_ts) if luz.ultimo_ts else None,
        "temp_c": redondear(temp.metrica),
        "temp_tasa_c_min": redondear(temp.tasa),
        "temp_condicion": temp.condicion if temp.ultimo_ts else None,
        "temp_ts": int(temp.ultimo_ts) if temp.ultimo_ts else None,
        "humedad_pct": redondear(senales["humedad"].metrica),
        "humedad_ts": int(senales["humedad"].ultimo_ts) if senales["humedad"].ultimo_ts else None,
        "humedad_vigente": (
            senales["humedad"].ultima_en_vivo is not None
            and ahora - senales["humedad"].ultima_en_vivo <= LIMITE_SIN_DATOS_S
            and nodos_online.get("esp32_1") is not False
        ),
        "humo_adc": redondear(humo.metrica, 0),
        "humo_aumento_pct": redondear(humo.aumento),
        "humo_linea_base": redondear(humo.linea_base, 0),
        "humo_condicion": humo.condicion if humo.ultimo_ts else None,
        "humo_ts": int(humo.ultimo_ts) if humo.ultimo_ts else None,
        # Umbrales vigentes, para que el dashboard dibuje las mismas líneas que usa el Edge.
        "umbrales": {
            "luz_alta_pct": UMBRAL_LUZ_ALTA_PCT,
            "luz_subida_pct": SUBIDA_LUZ_PCT,
            "temp_alta_c": UMBRAL_TEMP_ALTA_C,
            "temp_tasa_c_min": UMBRAL_TASA_C_MIN,
            "humo_leve_pct": UMBRAL_HUMO_LEVE_PCT,
            "humo_denso_pct": UMBRAL_HUMO_DENSO_PCT,
        },
    }


def dato_vigente(s, ahora):
    nodo_offline = nodos_online.get(NODO_DE_SENAL[s.nombre]) is False
    return (s.ultima_en_vivo is not None and ahora - s.ultima_en_vivo <= LIMITE_SIN_DATOS_S
            and not nodo_offline)


def kpi_humo(ahora):
    """KPI 1 · Elevación de humo sobre la línea base, con los datos que lo producen."""
    s = senales["humo"]
    if not dato_vigente(s, ahora):
        situacion = "sin_dato"           # más de 15 s sin lectura o ESP32-2 desconectado
    elif s.condicion == "calentando":
        situacion = "calentando"
    elif s.linea_base is None:
        situacion = "calibrando"
    else:
        situacion = "ok"
    e = s.aumento if situacion == "ok" else None
    rango, puntos = rango_humo(e) if e is not None else (None, 0)
    return {
        "kpi": "elevacion_humo",
        "nombre": "Elevación de humo sobre la línea base",
        "formula": "E = (H - L) / L x 100",
        "unidad": "%",
        "situacion": situacion,
        "valor_pct": redondear(max(0.0, e)) if e is not None else None,   # negativo se muestra 0
        "valor_crudo_pct": redondear(e, 2) if e is not None else None,
        "rango": rango,
        "puntos": puntos,
        "h_promedio_adc": redondear(s.h_promedio),
        "h_muestras": len(s.ultimas_vivo),
        "l_linea_base_adc": redondear(s.linea_base),
        "l_muestras": len(s.base_humo),
        "l_muestras_requeridas": MUESTRAS_BASE_HUMO,
        "ultima_lectura_adc": redondear(s.metrica, 0),
        "umbral_leve_pct": UMBRAL_HUMO_LEVE_PCT,
        "umbral_denso_pct": UMBRAL_HUMO_DENSO_PCT,
        "ts_dato": int(s.ultimo_ts) if s.ultimo_ts else None,
        "ts": int(ahora),
    }


def kpi_temperatura(ahora):
    """KPI 2 · Velocidad de aumento de temperatura (°C/min), con las muestras usadas."""
    s = senales["temperatura"]
    recortar_ventana(s, ahora)
    muestras = sorted(s.ventana_vivo)
    vigente = dato_vigente(s, ahora)
    k = pendiente_por_minuto(muestras) if vigente else None
    if not vigente:
        situacion = "sin_dato"
    elif k is None:
        situacion = "insuficiente"       # menos de 3 muestras o menos de 10 s entre ellas
    else:
        situacion = "ok"
    return {
        "kpi": "velocidad_temperatura",
        "nombre": "Velocidad de aumento de temperatura",
        "formula": "K = 60 x sum((ti - t_prom)(Ti - T_prom)) / sum((ti - t_prom)^2)",
        "unidad": "°C/min",
        "situacion": situacion,
        "valor_c_min": redondear(k, 2) if k is not None else None,
        "tendencia": (None if k is None else "aumento" if k > 0.5 else "enfriamiento" if k < -0.5
                      else "estable"),
        "alerta": k is not None and k >= UMBRAL_TASA_C_MIN,
        "umbral_c_min": UMBRAL_TASA_C_MIN,
        "temp_c": redondear(s.metrica),
        "ventana_s": VENTANA_S,
        "muestras": [[round(t, 1), round(v, 2)] for t, v in muestras],
        "ts_dato": int(s.ultimo_ts) if s.ultimo_ts else None,
        "ts": int(ahora),
    }


def kpi_luz(ahora):
    """KPI 3 · Subida de iluminación sobre los últimos 60 s, con los datos que la producen."""
    s = senales["luz"]
    vigente = dato_vigente(s, ahora)
    if not vigente:
        situacion = "sin_dato"
    elif s.variacion is None:
        situacion = "insuficiente"       # primera lectura: no hay promedio previo
    else:
        situacion = "ok"
    ok = situacion == "ok"
    motivo, puntos = motivo_luz(s.metrica, s.variacion) if ok else ("normal", 0)
    return {
        "kpi": "subida_luz",
        "nombre": "Subida de iluminación sobre los últimos 60 s",
        "formula": "S = I - I_prom60",
        "unidad": "pts",
        "situacion": situacion,
        "valor_pts": redondear(s.variacion) if ok else None,
        "i_pct": redondear(s.metrica),
        "i_promedio_pct": redondear(s.promedio_previo),
        "muestras_promedio": len(s.ventana) - 1 if s.ventana else 0,
        "motivo": motivo,
        "anomala": puntos > 0,
        "puntos": puntos,
        "umbral_subida_pts": SUBIDA_LUZ_PCT,
        "umbral_nivel_pct": UMBRAL_LUZ_ALTA_PCT,
        "ts_dato": int(s.ultimo_ts) if s.ultimo_ts else None,
        "ts": int(ahora),
    }


def publicar_kpis(cliente, ahora):
    cliente.publish(TOPICO_KPI_LUZ, json.dumps(kpi_luz(ahora)), qos=1, retain=True)
    cliente.publish(TOPICO_KPI_HUMO, json.dumps(kpi_humo(ahora)), qos=1, retain=True)
    cliente.publish(TOPICO_KPI_TEMPERATURA, json.dumps(kpi_temperatura(ahora)), qos=1, retain=True)


def resumen_ventana(s, ahora, n=1):
    recortar_ventana(s, ahora)
    valores = [v for _, v in s.ventana if v is not None]
    return {
        "muestras": len(valores),
        "promedio": redondear(sum(valores) / len(valores), n) if valores else None,
        "minimo": redondear(min(valores), n) if valores else None,
        "maximo": redondear(max(valores), n) if valores else None,
    }


def estadisticas(ahora):
    luz = resumen_ventana(senales["luz"], ahora)
    temp = resumen_ventana(senales["temperatura"], ahora)
    humo = resumen_ventana(senales["humo"], ahora, 0)
    humedad = resumen_ventana(senales["humedad"], ahora)
    return {
        "ventana_s": VENTANA_S,
        "muestras_luz": luz["muestras"],
        "luz_ultima_pct": redondear(senales["luz"].metrica),
        "luz_promedio_pct": luz["promedio"],
        "luz_minima_pct": luz["minimo"],
        "luz_maxima_pct": luz["maximo"],
        "muestras_temperatura": temp["muestras"],
        "temperatura_ultima_c": redondear(senales["temperatura"].metrica),
        "temperatura_promedio_c": temp["promedio"],
        "temperatura_minima_c": temp["minimo"],
        "temperatura_maxima_c": temp["maximo"],
        "muestras_humedad": humedad["muestras"],
        "humedad_ultima_pct": redondear(senales["humedad"].metrica),
        "humedad_promedio_pct": humedad["promedio"],
        "humedad_minima_pct": humedad["minimo"],
        "humedad_maxima_pct": humedad["maximo"],
        "muestras_humo": humo["muestras"],
        "humo_promedio_adc": humo["promedio"],
        "humo_minimo_adc": humo["minimo"],
        "humo_maximo_adc": humo["maximo"],
        "integridad": {n: {"perdidas": s.perdidas, "duplicadas": s.duplicadas}
                       for n, s in senales.items()},
        # Compatibles con el avance 4: contadores de la luz.
        "lecturas_perdidas": senales["luz"].perdidas,
        "duplicados_descartados": senales["luz"].duplicadas,
        "ts": int(ahora),
    }


# ---------- Registro CSV ----------
def preparar_csv():
    """Si el CSV es de una versión anterior (otras columnas), lo guarda aparte y empieza uno nuevo."""
    if not ARCHIVO_CSV.exists():
        return
    with ARCHIVO_CSV.open(encoding="utf-8-sig") as f:
        encabezado = f.readline().strip().split(",")
    if encabezado != COLUMNAS_CSV:
        respaldo = ARCHIVO_CSV.with_name(f"lecturas_hasta_{datetime.now():%Y%m%d_%H%M%S}.csv")
        ARCHIVO_CSV.rename(respaldo)
        log(f"CSV anterior guardado como {respaldo.name}")


def escribir_csv(fila):
    CARPETA_REGISTROS.mkdir(exist_ok=True)
    nuevo = not ARCHIVO_CSV.exists()
    with ARCHIVO_CSV.open("a", newline="", encoding="utf-8-sig" if nuevo else "utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNAS_CSV)
        if nuevo:
            w.writeheader()
        w.writerow(fila)


# ---------- Publicación ----------
def publicar_estado(cliente, estado):
    global ultimo_estado
    cliente.publish(TOPICO_ESTADO, json.dumps(estado), qos=1, retain=True)
    clave = (estado["estado"], estado["puntos"], tuple(estado["faltantes"]), estado["humedad_vigente"])
    if clave != ultimo_estado:
        extra = f"  faltan: {', '.join(estado['faltantes'])}" if estado["faltantes"] else ""
        log(f"ESTADO → {estado['estado'].upper()} ({estado['puntos']} pts){extra}")
    ultimo_estado = clave
    if avisador_correo is not None:
        avisador_correo.actualizar(estado)


# ---------- Procesamiento de mensajes ----------
def validar_lectura(datos):
    if not isinstance(datos, dict):
        return "se esperaba un objeto JSON"
    requeridos = {"dispositivo": str, "valor": (int, float), "unidad": str, "secuencia": int}
    for campo, tipo in requeridos.items():
        if not isinstance(datos.get(campo), tipo) or isinstance(datos.get(campo), bool):
            return f"campo '{campo}' ausente o inválido"
    if not math.isfinite(datos["valor"]):
        return "valor no finito"
    return None


def procesar_lectura(cliente, senal_nombre, datos, recibido):
    if senal_nombre in NODO_DE_SENAL and datos["dispositivo"] != NODO_DE_SENAL[senal_nombre]:
        log(f"identidad no valida para {senal_nombre}, se ignora")
        return
    s = senales.get(senal_nombre)
    if s is None:
        log(f"señal desconocida '{senal_nombre}', se ignora")
        return
    # Un valor fuera de rango se descarta antes de tocar la secuencia.
    metrica, unidad_metrica = metrica_de(senal_nombre, datos)
    if metrica is None:
        log(f"{senal_nombre}: valor fuera de rango ({datos['valor']}), se descarta")
        return

    secuencia = datos["secuencia"]
    diferido = bool(datos.get("diferido", False))
    evento = []

    # Reinicios, duplicados (QoS 1 puede entregar dos veces) y huecos.
    # El ESP32 numera desde 1 en cada arranque: una secuencia 1, o muy por debajo
    # de la última, es un reinicio y se revisa antes que los duplicados.
    if s.ultima_secuencia is not None and (
            (secuencia == 1 and s.ultima_secuencia > 1)
            or secuencia < s.ultima_secuencia - REINICIO_SI_BAJA):
        evento.append("reinicio_nodo")
        log(f"{senal_nombre}: el nodo se reinició (secuencia {s.ultima_secuencia} → {secuencia})")
        s.vistas.clear()
        s.ultima_secuencia = None
    if secuencia in s.vistas:
        s.duplicadas += 1
        log(f"{senal_nombre}: secuencia {secuencia} duplicada, se descarta")
        return
    if s.ultima_secuencia is not None and secuencia > s.ultima_secuencia + 1:
        hueco = secuencia - s.ultima_secuencia - 1
        s.perdidas += hueco
        evento.append(f"hueco_{hueco}")
        log(f"{senal_nombre}: faltan {hueco} lecturas antes de la secuencia {secuencia}")
    s.vistas.append(secuencia)
    s.ultima_secuencia = secuencia

    # Marca de tiempo de origen; si el ESP32 aún no tenía NTP se usa la de recepción.
    ts = datos.get("ts")
    ts_valido = isinstance(ts, (int, float)) and ts >= TS_MINIMO_VALIDO
    ts_origen = ts if ts_valido else recibido
    # Una lectura que el broker guardó mientras el Edge estaba fuera llega vieja:
    # se registra igual que una diferida, pero no decide el estado actual.
    atrasada = not diferido and recibido - ts_origen > LIMITE_SIN_DATOS_S

    recortar_ventana(s, recibido)
    promedio_previo = promedio(s)
    variacion = metrica - promedio_previo if promedio_previo is not None else 0.0
    if ts_origen >= recibido - VENTANA_S:   # una diferida vieja no entra a la ventana actual
        s.ventana.append((ts_origen, metrica))

    if diferido or atrasada:
        # Se registran, pero el estado actual se decide con lecturas en vivo.
        condicion, puntos_lectura = "registro", 0
        estado = evaluar_estado(recibido)
        evento.append("diferida" if diferido else "atrasada")
    else:
        s.ultima_en_vivo = recibido
        s.ultimo_ts = ts_origen
        s.metrica = metrica
        s.ventana_vivo.append((ts_origen, metrica))
        evaluar_senal(s, promedio_previo, bool(datos.get("calentando", False)))
        condicion, puntos_lectura = s.condicion, s.puntos
        estado = evaluar_estado(recibido)
        publicar_estado(cliente, estado)
        if senal_nombre in ("humo", "temperatura", "luz"):
            publicar_kpis(cliente, recibido)

    if senal_nombre == "temperatura":
        detalle = f"KPI K {s.tasa:+.1f} °C/min" if s.tasa is not None else ""
    elif senal_nombre == "humo":
        detalle = (f"KPI E {s.aumento:+.1f} % (H {s.h_promedio:.0f} · L {s.linea_base:.0f})"
                   if s.aumento is not None else
                   f"línea base {len(s.base_humo)}/{MUESTRAS_BASE_HUMO}" if s.condicion == "calibrando" else "")
    else:
        detalle = ""

    prom_actual = promedio(s)
    escribir_csv({
        "recibido": ahora_txt(recibido),
        "ts_origen": ahora_txt(ts_origen),
        "ts_valido": ts_valido,
        "dispositivo": datos["dispositivo"],
        "senal": senal_nombre,
        "secuencia": secuencia,
        "valor": datos["valor"],
        "unidad": datos["unidad"],
        "metrica": round(metrica, 1),
        "unidad_metrica": unidad_metrica,
        "promedio_ventana": round(prom_actual, 1) if prom_actual is not None else "",
        "variacion": round(variacion, 1),
        "detalle": detalle,
        "condicion": condicion,
        "diferido": diferido,
        "puntos": estado["puntos"],
        "estado": estado["estado"],
        "evento": ";".join(evento),
    })

    marca = f"  ◆ {condicion.upper()} (+{puntos_lectura} pt)" if puntos_lectura else (
        f"  · {condicion}" if condicion not in ("normal", "registro") else "")
    tipo = "diferida" if diferido else "atrasada" if atrasada else "en vivo "
    prom_txt = f"{prom_actual:6.1f}" if prom_actual is not None else "   ---"
    extra = f"  {detalle}" if detalle else f"  Δ {variacion:+5.1f}"
    log(f"{senal_nombre:<11} {tipo} #{secuencia:<4} {metrica:6.1f} {unidad_metrica:<3} "
        f"prom {VENTANA_S}s {prom_txt}{extra}{marca}")


def on_connect(cliente, userdata, flags, reason_code, properties):
    global conectado_desde
    if reason_code.is_failure:
        log(f"no se pudo conectar al broker: {reason_code}")
        return
    conectado_desde = time.time()
    sesion = "recuperada" if flags.session_present else "nueva"
    log(f"conectado al broker {BROKER}:{PUERTO} como '{USUARIO_MQTT}' (sesión persistente {sesion})")
    cliente.subscribe([(TOPICO_LECTURAS, 1)] + [(t, 1) for t in TOPICOS_CONEXIONES])
    cliente.publish(TOPICO_CONEXION_EDGE, json.dumps({"nodo": "edge", "conexion": "online"}),
                    qos=1, retain=True)


def on_disconnect(cliente, userdata, flags, reason_code, properties):
    log(f"desconectado del broker ({reason_code}); paho reintentará solo")
    # El broker echa a un cliente cuando otro entra con el mismo client ID: si la
    # conexión duró unos segundos, casi seguro hay otro Edge corriendo.
    if conectado_desde is not None and time.time() - conectado_desde < 10:
        log(f"  ¿hay otro Edge abierto? Dos Edge con el client ID '{CLIENT_ID}' se desconectan "
            f"uno al otro sin parar; cierra uno de los dos")


def on_message(cliente, userdata, msg):
    recibido = time.time()
    if not msg.payload:
        return   # mensaje vacío: alguien borró un retenido
    try:
        datos = json.loads(msg.payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        log(f"mensaje no válido en {msg.topic}, se descarta")
        return

    if not isinstance(datos, dict):
        log(f"mensaje en {msg.topic} descartado: se esperaba un objeto JSON")
        return

    with lock:
        if msg.topic.startswith("incendios/conexion/"):
            nodo = msg.topic.rsplit("/", 1)[1]
            if nodo == "edge":
                return
            online = datos.get("conexion") == "online"
            if nodos_online.get(nodo) != online:
                log(f"nodo {nodo}: {'ONLINE' if online else 'OFFLINE'}")
            nodos_online[nodo] = online
            publicar_estado(cliente, evaluar_estado(recibido))
            return

        error = validar_lectura(datos)
        if error:
            log(f"lectura en {msg.topic} descartada: {error}")
            return
        procesar_lectura(cliente, msg.topic.rsplit("/", 1)[1], datos, recibido)


def main():
    global avisador_correo
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    preparar_csv()
    avisador_correo = crear_avisador(Path(__file__).with_name("correo_config.json"), log)

    cliente = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=CLIENT_ID,
                          clean_session=False)
    cliente.username_pw_set(USUARIO_MQTT, contrasena_mqtt(USUARIO_MQTT))
    cliente.will_set(TOPICO_CONEXION_EDGE, json.dumps({"nodo": "edge", "conexion": "offline"}),
                     qos=1, retain=True)
    cliente.reconnect_delay_set(min_delay=1, max_delay=30)
    cliente.on_connect = on_connect
    cliente.on_disconnect = on_disconnect
    cliente.on_message = on_message

    log(f"Edge iniciando · señales activas: {', '.join(sorted(SENALES_ACTIVAS))} · CSV: {ARCHIVO_CSV}")
    log(f"KPI humo: línea base con {MUESTRAS_BASE_HUMO} lecturas, H con {MUESTRAS_H_HUMO} · "
        f"KPI temperatura: ventana de {VENTANA_S} s · broker {BROKER}:{PUERTO}")
    cliente.connect(BROKER, PUERTO, keepalive=KEEPALIVE_S)
    cliente.loop_start()

    proxima_estadistica = time.time() + ESTADISTICAS_CADA_S
    proximos_kpi = time.time() + KPI_CADA_S
    try:
        while True:
            time.sleep(1)
            ahora = time.time()
            with lock:
                # Detecta datos faltantes aunque no lleguen mensajes.
                estado = evaluar_estado(ahora)
                clave = (estado["estado"], estado["puntos"], tuple(estado["faltantes"]), estado["humedad_vigente"])
                if clave != ultimo_estado:
                    publicar_estado(cliente, estado)
                if ahora >= proximos_kpi:
                    # Aunque no lleguen lecturas, el estado y los KPI se republican cada 5 s:
                    # así el dashboard distingue "nodos sin datos" de "Edge caído".
                    proximos_kpi = ahora + KPI_CADA_S
                    publicar_estado(cliente, estado)
                    publicar_kpis(cliente, ahora)
                if ahora >= proxima_estadistica:
                    proxima_estadistica = ahora + ESTADISTICAS_CADA_S
                    stats = estadisticas(ahora)
                    cliente.publish(TOPICO_ESTADISTICAS, json.dumps(stats), qos=0, retain=True)
                    log(f"estadísticas {VENTANA_S}s: luz prom {stats['luz_promedio_pct']} % · "
                        f"temp máx {stats['temperatura_maxima_c']} °C · "
                        f"humo máx {stats['humo_maximo_adc']} ADC")
    except KeyboardInterrupt:
        log("deteniendo Edge")
    finally:
        info = cliente.publish(TOPICO_CONEXION_EDGE,
                               json.dumps({"nodo": "edge", "conexion": "offline"}), qos=1, retain=True)
        info.wait_for_publish(timeout=2)
        cliente.loop_stop()
        cliente.disconnect()
        if avisador_correo is not None:
            avisador_correo.cerrar()


if __name__ == "__main__":
    main()
