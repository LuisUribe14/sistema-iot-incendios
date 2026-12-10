"""Aviso por Gmail al entrar en ALARMA. No necesita bibliotecas adicionales."""

import copy
import getpass
import json
import os
import queue
import smtplib
import ssl
import sys
import threading
import time
from datetime import datetime
from email.errors import HeaderParseError
from email.headerregistry import Address
from email.message import EmailMessage
from email.utils import format_datetime, make_msgid
from pathlib import Path
VARIABLE_PASSWORD = "SMTP_APP_PASSWORD"
def validar_correo(valor):
    if not isinstance(valor, str) or not valor or any(c.isspace() for c in valor):
        raise ValueError("Escribe cada dirección de correo sin espacios ni nombre de contacto")
    try:
        direccion = Address(addr_spec=valor)
    except (ValueError, HeaderParseError, IndexError):
        raise ValueError("Hay una dirección de correo inválida") from None
    if not direccion.username or not direccion.domain:
        raise ValueError("Las direcciones deben incluir usuario y dominio")
    return valor


def cargar_configuracion(ruta):
    ruta = Path(ruta)
    if not ruta.exists():
        return None
    with ruta.open(encoding="utf-8-sig") as archivo:
        config = json.load(archivo)
    if not isinstance(config, dict) or not isinstance(config.get("habilitado"), bool):
        raise ValueError("correo_config.json debe incluir habilitado: true o false")
    if not config["habilitado"]:
        return None
    gmail = validar_correo(config.get("gmail"))
    fuente = config.get("fuente_destinatarios", "fijos")
    if fuente not in ("fijos", "sesiones"):
        raise ValueError("La fuente de destinatarios debe ser fijos o sesiones")
    destinatarios = config.get("destinatarios", [])
    if fuente == "fijos":
        if not isinstance(destinatarios, list) or not destinatarios:
            raise ValueError("Agrega al menos un destinatario a correo_config.json")
        destinatarios = list(dict.fromkeys(validar_correo(d) for d in destinatarios))
    else:
        destinatarios = []
    zona = config.get("zona", "Cocina")
    if not isinstance(zona, str) or not zona.strip() or "\n" in zona or "\r" in zona:
        raise ValueError("La zona debe ser un texto en una sola línea")
    resultado = {"gmail": gmail, "destinatarios": destinatarios, "zona": zona.strip()}
    if fuente == "sesiones":
        resultado["archivo_suscriptores"] = str(ruta.resolve().parent.parent / "dashboard" / "datos_usuarios" / "suscriptores.json")
    return resultado


def destinatarios_actuales(config, ahora=None):
    """Solo sesiones vigentes con avisos activados; nunca lee las contraseñas."""
    archivo = config.get("archivo_suscriptores")
    if archivo is None:
        return list(config["destinatarios"])
    ruta = Path(archivo)
    if not ruta.exists():
        return []
    datos = json.loads(ruta.read_text(encoding="utf-8-sig"))
    if datos.get("version") != 1 or not isinstance(datos.get("suscriptores"), list):
        raise ValueError("Formato inválido en suscriptores.json")
    ahora = time.time() if ahora is None else ahora
    correos = []
    for usuario in datos["suscriptores"]:
        if isinstance(usuario, dict) and isinstance(usuario.get("vence"), (int, float)) and usuario["vence"] > ahora:
            correos.append(validar_correo(usuario.get("email")))
    return list(dict.fromkeys(correos))


def crear_mensaje(config, estado):
    mensaje = EmailMessage()
    momento = datetime.fromtimestamp(estado["ts"]).astimezone()
    mensaje["From"] = config["gmail"]
    # Los destinatarios reales van en el sobre SMTP, sin exponer correos de otros usuarios.
    mensaje["To"] = config["gmail"]
    mensaje["Subject"] = f"[ALARMA] Detector de incendios - {config['zona']}"
    mensaje["Date"] = format_datetime(momento)
    mensaje["Message-ID"] = make_msgid()
    puntos = estado.get("puntos_por_senal", {})
    faltantes = estado.get("faltantes", [])

    def lectura(senal, campo, unidad):
        valor = estado.get(campo)
        return "sin dato vigente" if senal in faltantes or valor is None else f"{valor} {unidad}"

    lineas = [
        f"Se activó la alarma del detector de incendios en {config['zona']}.",
        f"Fecha y hora: {momento:%Y-%m-%d %H:%M:%S %z}",
        f"Estado: ALARMA | Total: {estado['puntos']} puntos (umbral: 2)",
        "",
        "Señales que aportaron puntos:",
    ]
    nombres = {"temperatura": "Temperatura", "humo": "Humo", "luz": "Luz"}
    lineas.extend(f"- {nombre}: {puntos.get(senal, 0)} punto(s)"
                  for senal, nombre in nombres.items() if puntos.get(senal, 0) > 0)
    lineas.extend([
        "", "Lecturas al activarse la alarma:",
        f"- Temperatura: {lectura('temperatura', 'temp_c', '°C')}",
        f"- Velocidad de temperatura: {lectura('temperatura', 'temp_tasa_c_min', '°C/min')}",
        f"- Humo sobre la línea base: {lectura('humo', 'humo_aumento_pct', '%')}",
        f"- Iluminación: {lectura('luz', 'luz_pct', '%')}",
    ])
    if faltantes:
        lineas.append(f"Señales sin datos vigentes: {', '.join(faltantes)}.")
    lineas.extend(["", "Aviso automático del prototipo académico de detección de incendios."])
    mensaje.set_content("\n".join(lineas))
    return mensaje


def enviar_gmail(config, password, mensaje, destinatarios):
    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=10,
                          context=ssl.create_default_context()) as smtp:
        smtp.login(config["gmail"], password)
        return smtp.send_message(mensaje, from_addr=config["gmail"], to_addrs=destinatarios)


class AvisadorCorreo:
    """Un aviso por activación; se rearma cuando el estado sale de ALARMA.

    La cola y el hilo evitan bloquear el procesamiento de sensores. Los avisos
    pendientes y el estado del episodio se conservan solo mientras corre el Edge.
    """

    def __init__(self, config, password, log):
        self.config = config
        self.password = password
        self.log = log
        self.episodio_activo = False
        self.cola = queue.Queue()
        self.detener = threading.Event()
        self.hilo = threading.Thread(target=self._trabajar, name="correo-alarma", daemon=True)
        self.hilo.start()

    def actualizar(self, estado):
        if estado["estado"] != "alarma":
            self.episodio_activo = False
        elif estado["estado"] == "alarma" and estado["puntos"] >= 2 and not self.episodio_activo:
            self.episodio_activo = True
            self.cola.put(copy.deepcopy(estado))
            self.log("CORREO: alarma en cola para enviar por Gmail")

    def _trabajar(self):
        while True:
            estado = self.cola.get()
            try:
                if estado is None:
                    return
                self._enviar(estado)
            except Exception as error:
                # Un fallo del correo nunca debe detener el Edge. No registrar credenciales.
                self.log(f"CORREO: no se pudo preparar el aviso ({type(error).__name__})")
            finally:
                self.cola.task_done()

    def _enviar(self, estado):
        pendientes = destinatarios_actuales(self.config)
        if not pendientes:
            self.log("CORREO: sin destinatarios con sesión activa y avisos habilitados")
            return
        mensaje = crear_mensaje(self.config, estado)
        for intento in range(3):
            if self.detener.is_set():
                return
            if intento:
                activos = set(destinatarios_actuales(self.config))
                pendientes = [email for email in pendientes if email in activos]
                if not pendientes:
                    self.log("CORREO: los destinatarios pendientes ya no tienen los avisos activos")
                    return
            try:
                rechazados = enviar_gmail(self.config, self.password, mensaje, pendientes)
                pendientes = list(rechazados)
                if not pendientes:
                    self.log("CORREO: Gmail aceptó el aviso para todos los destinatarios")
                    return
            except smtplib.SMTPAuthenticationError:
                self.log("CORREO: Gmail rechazó el acceso; revisa la contraseña de aplicación")
                return
            except smtplib.SMTPRecipientsRefused as error:
                pendientes = list(error.recipients)
            except (OSError, smtplib.SMTPException):
                pass
            self.log(f"CORREO: intento {intento + 1}/3 sin completar el envío")
            if intento < 2 and self.detener.wait(5 * (intento + 1)):
                return
        self.log("CORREO: aviso no enviado a todos los destinatarios; revisa Internet y la configuración")

    def cerrar(self):
        self.detener.set()
        self.cola.put(None)
        self.hilo.join(timeout=2)


def crear_avisador(ruta, log):
    try:
        config = cargar_configuracion(ruta)
        if config is None:
            log("CORREO: deshabilitado; configura edge/correo_config.json para activarlo")
            return None
        password = os.environ.get(VARIABLE_PASSWORD, "").replace(" ", "")
        if not password and sys.stdin.isatty():
            password = getpass.getpass("Contraseña de aplicación de Gmail (oculta): ").replace(" ", "")
        if not password:
            log(f"CORREO: deshabilitado; falta la contraseña de aplicación ({VARIABLE_PASSWORD})")
            return None
        avisador = AvisadorCorreo(config, password, log)
        log("CORREO: habilitado; un aviso cada vez que el sistema entra en ALARMA")
        return avisador
    except (OSError, ValueError, EOFError):
        log("CORREO: deshabilitado por configuración inválida; revisa edge/correo_config.json")
        return None
