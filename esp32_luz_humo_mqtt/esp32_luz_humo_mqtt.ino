/*
  Una placa, dos sensores · LDR (luz) + MQ-2 (humo) con Wi-Fi y MQTT
  Detector temprano de incendios multisensor con ESP32 · ITSON · UCII

  Mientras el ESP32-2 del equipo no está armado, esta placa lleva la LDR y el MQ-2.
  Para el broker y el Edge sigue habiendo dos nodos: abre DOS clientes MQTT, cada uno
  con su identidad, su usuario y su última voluntad (LWT):
      · esp32_3 (usuario esp32_luz)  → incendios/cocina/luz,  incendios/conexion/esp32_3
      · esp32_2 (usuario esp32_humo) → incendios/cocina/humo, incendios/conexion/esp32_2
  Así no cambia nada en el Edge, los permisos de RabbitMQ ni el dashboard, y cuando
  llegue la placa del ESP32-2 basta con volver a los dos firmwares separados.

  Cada 5 s lee las dos señales (16 muestras promediadas) y publica con QoS 1. El MQ-2
  manda "calentando": true sus primeros 3 min. Sin conexión, cada nodo guarda sus
  lecturas en su propio búfer circular y las reenvía al reconectar con "diferido": true.

  Conexión:
      LDR (divisor de voltaje)                 MQ-2 (módulo de 4 pines)
      3V3 ── LDR ──┬── GPIO34 (D34)            VIN (5 V) ── VCC
                   │                           GND ──────── GND
                 10 kΩ                         AO ── 10 kΩ ──┬── GPIO35 (D35)
                   │                                         │
      GND ─────────┘                                       10 kΩ
                                                             │
                                               GND ──────────┘
                                               DO: sin conectar

  El MQ-2 se alimenta a 5 V y su AO llega a 5 V: las dos resistencias iguales de
  10 kΩ lo bajan a la mitad, 2.5 V como máximo. Nunca conectes AO directo al ESP32.
  (Con 10 kΩ arriba y 15 kΩ abajo llegaría a 3.0 V; también sirve.)
  GPIO34 y GPIO35 son del ADC1: siguen leyendo con el Wi-Fi activo (el ADC2 no).

  Antes de subirlo: revisa secretos.h (Wi-Fi y los dos usuarios del broker).

  Versión final:
    · USAR_MQ2 = false: solo la LDR; el humo lo publica el simulador.
    · Se une a la primera red Wi-Fi configurada en secretos.h.
    · Busca el broker solo: prueba BROKER_IP_PREFERIDA y, si ahí no responde, recorre su
      red local hasta encontrar la PC con el puerto 1884 abierto. Así no hay que cambiar la
      IP al llevarla a la escuela; basta con que la PC de RabbitMQ esté en la misma red.
*/

#include <WiFi.h>
#include <WiFiMulti.h>
#include <time.h>
#include "mqtt_client.h"   // esp-mqtt de Espressif, incluido en el core ESP32
#include "secretos.h"
// InfluxDB Cloud (Práctica 05): biblioteca "ESP8266 Influxdb" de Tobias Schürg.
// Compilar con Tools > Partition Scheme > "Huge APP (3MB No OTA/1MB SPIFFS)".
#include <InfluxDbClient.h>
#include <InfluxDbCloud.h>
#include "influx_secretos.h"   // INFLUXDB_URL, INFLUXDB_TOKEN, INFLUXDB_ORG, INFLUXDB_BUCKET

// Redes de respaldo opcionales en secretos.h (WIFI_SSID_2, WIFI_SSID_3).
#ifndef WIFI_SSID_2
#define WIFI_SSID_2 ""
#define WIFI_PASSWORD_2 ""
#endif
#ifndef WIFI_SSID_3
#define WIFI_SSID_3 ""
#define WIFI_PASSWORD_3 ""
#endif

// ---------- Configuración ----------
// 1884 = complemento MQTT de RabbitMQ (tercer avance) · 1883 = Mosquitto
// Primero prueba esta IP. Si ahí no hay broker (otra red, otra PC), busca en su red
// local la computadora que tenga abierto el puerto 1884 y usa esa.
// 192.168.1.100 = laptop de Luis en su hotspot (la misma IP que usa el ESP32-1).
// En casa (192.168.1.100) la encuentra con la búsqueda, en unos segundos.
const char *BROKER_IP_PREFERIDA = "192.168.1.100";
const uint16_t BROKER_PUERTO = 1884;
char brokerUri[40] = "";                 // la que se usa: mqtt://<ip>:1884
const int KEEPALIVE_S = 15;
const unsigned long REBUSCAR_BROKER_MS = 60000;  // sin broker tanto tiempo: vuelve a buscar

const int PIN_LDR = 34;             // D34 · ADC1
const int PIN_MQ2 = 35;             // D35 · ADC1
// Versión final: el MQ-2 ya no está conectado. Con false la placa solo es el nodo de luz
// (esp32_3): no abre el cliente esp32_2 ni publica humo, así D35 al aire no da lecturas falsas.
const bool USAR_MQ2 = false;
const int PIN_LED = 2;              // encendido = los dos nodos conectados; parpadea = solo uno

const unsigned long CALENTAMIENTO_MS = 180000;   // 3 min de calentador antes de confiar en el MQ-2

const unsigned long PERIODO_MS = 5000;   // una lectura de cada sensor cada 5 s
const int MUESTRAS = 16;                 // cada lectura promedia 16 muestras
const int PAUSA_MUESTRA_MS = 2;

const unsigned long ESPERA_MIN_MS = 1000;   // reintentos: 1, 2, 4, 8, 16 y 30 s
const unsigned long ESPERA_MAX_MS = 30000;
const unsigned long PAUSA_REENVIO_MS = 50;  // entre lecturas diferidas

const time_t TS_MINIMO_VALIDO = 1700000000;  // antes de esto, NTP no ha sincronizado
const int CAPACIDAD_BUFER = 360;             // 30 min a una lectura cada 5 s, por nodo

// ---------- Un nodo lógico: identidad, búfer y conexión ----------
struct Lectura {
  uint16_t adc;
  bool calentando;
  uint32_t secuencia;
  uint32_t ts;      // segundos Unix; 0 si aún no había hora de NTP
};

struct Nodo {
  // Identidad
  const char *nombre;          // client ID y "dispositivo" del JSON
  const char *usuario;
  const char *contrasena;
  const char *topicoLectura;
  const char *topicoConexion;
  const char *msgOnline;
  const char *msgOffline;
  bool esHumo;                 // agrega "calentando" al JSON
  // Búfer circular
  Lectura bufer[CAPACIDAD_BUFER];
  int buferInicio;
  int buferCantidad;
  uint32_t descartadas;
  // Conexión
  esp_mqtt_client_handle_t mqtt;
  volatile bool conectado;
  volatile bool anunciarOnline;
  volatile int codigoRechazo;
  unsigned long espera;
  unsigned long tReintento;
  unsigned long tReenvio;
  uint32_t secuencia;
};

Nodo luz = {"esp32_3", MQTT_USUARIO_LUZ, MQTT_CONTRASENA_LUZ,
            "incendios/cocina/luz", "incendios/conexion/esp32_3",
            "{\"nodo\":\"esp32_3\",\"conexion\":\"online\"}",
            "{\"nodo\":\"esp32_3\",\"conexion\":\"offline\"}", false};

Nodo humo = {"esp32_2", MQTT_USUARIO_HUMO, MQTT_CONTRASENA_HUMO,
             "incendios/cocina/humo", "incendios/conexion/esp32_2",
             "{\"nodo\":\"esp32_2\",\"conexion\":\"online\"}",
             "{\"nodo\":\"esp32_2\",\"conexion\":\"offline\"}", true};

void buferPush(Nodo &n, const Lectura &l) {
  if (n.buferCantidad == CAPACIDAD_BUFER) {
    // Lleno: sobrescribe la más antigua; el Edge verá el hueco en la secuencia.
    n.buferInicio = (n.buferInicio + 1) % CAPACIDAD_BUFER;
    n.buferCantidad--;
    n.descartadas++;
  }
  n.bufer[(n.buferInicio + n.buferCantidad) % CAPACIDAD_BUFER] = l;
  n.buferCantidad++;
}

void buferPop(Nodo &n) {
  n.buferInicio = (n.buferInicio + 1) % CAPACIDAD_BUFER;
  n.buferCantidad--;
}

// ---------- Wi-Fi y búsqueda del broker ----------
WiFiMulti redes;
unsigned long tRevisionWifi = 0;

void agregarRedes() {
  redes.addAP(WIFI_SSID, WIFI_PASSWORD);
  if (strlen(WIFI_SSID_2) > 0) redes.addAP(WIFI_SSID_2, WIFI_PASSWORD_2);
  if (strlen(WIFI_SSID_3) > 0) redes.addAP(WIFI_SSID_3, WIFI_PASSWORD_3);
}

// Sin Wi-Fi, cada 10 s busca la mejor de las redes conocidas (bloquea hasta 6 s).
void revisarWifi(unsigned long ahora) {
  if (WiFi.status() == WL_CONNECTED || ahora - tRevisionWifi < 10000) return;
  tRevisionWifi = ahora;
  Serial.println("# buscando Wi-Fi entre las redes conocidas...");
  if (redes.run(6000) == WL_CONNECTED)
    Serial.printf("# Wi-Fi: %s · IP %s\n", WiFi.SSID().c_str(), WiFi.localIP().toString().c_str());
}

bool puertoAbierto(IPAddress ip, int timeoutMs) {
  WiFiClient c;
  bool ok = c.connect(ip, BROKER_PUERTO, timeoutMs);
  c.stop();
  return ok;
}

// Deja en brokerUri la IP con el puerto 1884 abierto: la preferida o la primera de la red.
bool buscarBroker() {
  IPAddress preferida;
  preferida.fromString(BROKER_IP_PREFERIDA);
  IPAddress yo = WiFi.localIP(), mascara = WiFi.subnetMask();
  IPAddress encontrada;
  bool hay = false;
  if (puertoAbierto(preferida, 400)) {
    encontrada = preferida;
    hay = true;
  } else {
    uint32_t red = (uint32_t)yo & (uint32_t)mascara;            // en orden de bytes de IPAddress
    uint32_t anfitriones = ntohl(~(uint32_t)mascara);          // 255 en una /24, 15 en una /28
    if (anfitriones > 1022) anfitriones = 254;                  // redes enormes: solo los primeros
    Serial.printf("# buscando el broker (puerto %u) en %lu direcciones de la red...\n",
                  BROKER_PUERTO, (unsigned long)(anfitriones - 1));
    for (uint32_t h = 1; h < anfitriones && !hay; h++) {
      IPAddress ip(red | htonl(h));
      if (ip == yo) continue;
      if (puertoAbierto(ip, 80)) {
        encontrada = ip;
        hay = true;
      }
    }
  }
  if (!hay) {
    Serial.println("# no encontré ninguna PC con el puerto 1884 abierto en esta red");
    return false;
  }
  snprintf(brokerUri, sizeof(brokerUri), "mqtt://%s:%u", encontrada.toString().c_str(), BROKER_PUERTO);
  Serial.printf("# broker: %s\n", brokerUri);
  return true;
}

// ---------- MQTT ----------
void eventoMqtt(void *args, esp_event_base_t base, int32_t id, void *datos) {
  Nodo *n = (Nodo *)args;
  esp_mqtt_event_handle_t evento = (esp_mqtt_event_handle_t)datos;
  switch ((esp_mqtt_event_id_t)id) {
    case MQTT_EVENT_CONNECTED:
      n->conectado = true;
      n->anunciarOnline = true;
      break;
    case MQTT_EVENT_DISCONNECTED:
      n->conectado = false;
      break;
    case MQTT_EVENT_ERROR:
      if (evento->error_handle->error_type == MQTT_ERROR_TYPE_CONNECTION_REFUSED)
        n->codigoRechazo = evento->error_handle->connect_return_code;
      break;
    default:
      break;
  }
}

void iniciarMqtt(Nodo &n) {
  esp_mqtt_client_config_t cfg = {};
  cfg.broker.address.uri = brokerUri;
  cfg.credentials.client_id = n.nombre;
  cfg.credentials.username = n.usuario;
  cfg.credentials.authentication.password = n.contrasena;
  cfg.session.keepalive = KEEPALIVE_S;
  cfg.session.last_will.topic = n.topicoConexion;
  cfg.session.last_will.msg = n.msgOffline;
  cfg.session.last_will.qos = 1;
  cfg.session.last_will.retain = 1;
  // Sesión limpia (valor por defecto): el ESP32 no se suscribe a nada.
  // La reconexión la controla loop() con espera creciente.
  cfg.network.disable_auto_reconnect = true;

  n.espera = ESPERA_MIN_MS;
  n.mqtt = esp_mqtt_client_init(&cfg);
  esp_mqtt_client_register_event(n.mqtt, MQTT_EVENT_ANY, eventoMqtt, &n);
  esp_mqtt_client_start(n.mqtt);   // primer intento de conexión
  n.tReintento = millis() + n.espera;
}

bool publicarLectura(Nodo &n, const Lectura &l, bool diferido) {
  char json[192];
  snprintf(json, sizeof(json),
           "{\"dispositivo\":\"%s\",\"valor\":%u,\"unidad\":\"adc\","
           "\"secuencia\":%lu,\"ts\":%lu,\"diferido\":%s%s}",
           n.nombre, l.adc, (unsigned long)l.secuencia, (unsigned long)l.ts,
           diferido ? "true" : "false",
           n.esHumo ? (l.calentando ? ",\"calentando\":true" : ",\"calentando\":false") : "");
  int id = esp_mqtt_client_publish(n.mqtt, n.topicoLectura, json, 0, 1, 0);  // QoS 1, no retenido
  if (id < 0) return false;
  Serial.print(diferido ? "[diferida] " : "[en vivo]  ");
  Serial.println(json);
  return true;
}

// Paso 1 de loop(): publica una lectura nueva o la forma en el búfer.
void registrar(Nodo &n, uint16_t adc, bool calentando, uint32_t ts) {
  Lectura l = {adc, calentando, ++n.secuencia, ts};
  // Si hay lecturas pendientes, la nueva se forma detrás para respetar el orden.
  if (!n.conectado || n.buferCantidad > 0 || !publicarLectura(n, l, false)) {
    buferPush(n, l);
    Serial.printf("[bufer]    %s: secuencia %lu guardada (%d pendientes)\n",
                  n.nombre, (unsigned long)l.secuencia, n.buferCantidad);
  }
}

// Pasos 2 a 4 de loop(): reconexión, anuncio de online y reenvío de diferidas.
void atender(Nodo &n, unsigned long ahora) {
  if (n.mqtt == nullptr) return;

  if (!n.conectado && (long)(ahora - n.tReintento) >= 0) {
    if (n.codigoRechazo != 0) {
      Serial.printf("# %s: el broker rechazó la conexión (código %d): revisa su usuario y "
                    "contraseña en secretos.h\n", n.nombre, n.codigoRechazo);
      n.codigoRechazo = 0;
    }
    if (WiFi.status() == WL_CONNECTED) {
      Serial.printf("# %s: reintentando MQTT (siguiente en %lu s)\n", n.nombre, n.espera / 1000);
      esp_mqtt_client_reconnect(n.mqtt);
    } else {
      Serial.printf("# %s: esperando Wi-Fi (siguiente revisión en %lu s)\n", n.nombre, n.espera / 1000);
    }
    n.tReintento = ahora + n.espera;
    n.espera = min(n.espera * 2, ESPERA_MAX_MS);
  }

  if (n.conectado && n.anunciarOnline) {
    n.anunciarOnline = false;
    n.espera = ESPERA_MIN_MS;
    esp_mqtt_client_publish(n.mqtt, n.topicoConexion, n.msgOnline, 0, 1, 1);
    Serial.printf("# %s conectado al broker como '%s' · IP %s\n", n.nombre, n.usuario,
                  WiFi.localIP().toString().c_str());
    if (n.descartadas > 0) {
      Serial.printf("# %s: %lu lecturas se perdieron por búfer lleno\n", n.nombre,
                    (unsigned long)n.descartadas);
      n.descartadas = 0;
    }
  }

  if (n.conectado && n.buferCantidad > 0 && ahora - n.tReenvio >= PAUSA_REENVIO_MS) {
    n.tReenvio = ahora;
    if (publicarLectura(n, n.bufer[n.buferInicio], true)) buferPop(n);
  }
}

// ---------- InfluxDB Cloud ----------
// Cada 10 s escribe la última lectura de luz y humo en la medición "detector_incendios",
// con las etiquetas device, SSID y zona, como en la práctica. Si no hay red, la
// biblioteca guarda hasta 30 puntos y los reintenta. MQTT no depende de esto.
InfluxDBClient influx(INFLUXDB_URL, INFLUXDB_ORG, INFLUXDB_BUCKET, INFLUXDB_TOKEN, InfluxDbCloud2CACert);
Point puntoInflux("detector_incendios");
const unsigned long PERIODO_INFLUX_MS = 10000;
unsigned long tInflux = 0;
bool influxPreparado = false;
bool hayDatoInflux = false;
uint16_t ultimaLuzAdc = 0, ultimoHumoAdc = 0;

void prepararInflux() {   // una vez, cuando ya hay Wi-Fi y hora NTP (TLS la necesita)
  influxPreparado = true;
  influx.setWriteOptions(WriteOptions().writePrecision(WritePrecision::S).bufferSize(30));
  influx.setHTTPOptions(HTTPOptions().httpReadTimeout(5000));
  puntoInflux.addTag("device", "ESP32-3");
  puntoInflux.addTag("SSID", WiFi.SSID());
  puntoInflux.addTag("zona", "cocina");
  if (influx.validateConnection()) {
    Serial.print("[InfluxDB] Conectado exitosamente a ");
    Serial.println(influx.getServerUrl());
  } else {
    Serial.print("[InfluxDB] La conexion fallo: ");
    Serial.println(influx.getLastErrorMessage());
  }
}

void escribirInflux(uint32_t ts) {
  puntoInflux.clearFields();
  puntoInflux.addField("luz", ultimaLuzAdc / 4095.0 * 100.0);   // iluminación relativa en %
  puntoInflux.addField("luz_adc", (int)ultimaLuzAdc);
  if (USAR_MQ2) puntoInflux.addField("humo_adc", (int)ultimoHumoAdc);
  puntoInflux.addField("rssi", WiFi.RSSI());
  if (ts != 0) puntoInflux.setTime((unsigned long long)ts);
  Serial.print("[InfluxDB] Escribiendo: ");
  Serial.println(influx.pointToLineProtocol(puntoInflux));
  if (!influx.writePoint(puntoInflux)) {
    Serial.print("[InfluxDB] Fallo al escribir: ");
    Serial.println(influx.getLastErrorMessage());
  }
}

// ---------- Sensores ----------
unsigned long tLectura = 0;
bool primeraLectura = true;

uint16_t leerPromedio16(int pin) {
  uint32_t suma = 0;
  for (int i = 0; i < MUESTRAS; i++) {
    suma += analogRead(pin);
    delay(PAUSA_MUESTRA_MS);
  }
  return suma / MUESTRAS;
}

uint32_t ahoraUnix() {
  time_t t = time(nullptr);
  return t >= TS_MINIMO_VALIDO ? (uint32_t)t : 0;
}

// ---------- Programa ----------
void setup() {
  Serial.begin(115200);
  delay(500);
  pinMode(PIN_LED, OUTPUT);
  digitalWrite(PIN_LED, LOW);

  analogReadResolution(12);
  analogSetPinAttenuation(PIN_LDR, ADC_11db);
  analogSetPinAttenuation(PIN_MQ2, ADC_11db);

  Serial.println();
  if (USAR_MQ2) {
    Serial.println("# Una placa, dos nodos: LDR en GPIO34 (esp32_3) y MQ-2 en GPIO35 (esp32_2)");
    Serial.printf("# calentando el MQ-2 durante %lu s\n", CALENTAMIENTO_MS / 1000);
  } else {
    Serial.println("# Nodo de luz: LDR en GPIO34 (esp32_3) · MQ-2 desactivado");
  }

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);       // el Wi-Fi se recupera solo tras una caída
  agregarRedes();
  Serial.println("# buscando Wi-Fi entre las redes conocidas...");
  if (redes.run(10000) == WL_CONNECTED)
    Serial.printf("# Wi-Fi: %s · IP %s\n", WiFi.SSID().c_str(), WiFi.localIP().toString().c_str());
  configTime(0, 0, "pool.ntp.org", "time.google.com");  // ts en UTC
  // Los dos clientes MQTT arrancan en loop() cuando el Wi-Fi conecta por primera vez.
}

void loop() {
  unsigned long ahora = millis();

  revisarWifi(ahora);

  // Sin broker por más de 1 min (otra red u otra PC): vuelve a buscarlo y cambia la dirección.
  static unsigned long tBrokerVisto = 0, tBusqueda = 0;
  if (luz.conectado) tBrokerVisto = ahora;
  if (luz.mqtt != nullptr && !luz.conectado && WiFi.status() == WL_CONNECTED &&
      ahora - tBrokerVisto >= REBUSCAR_BROKER_MS && ahora - tBusqueda >= REBUSCAR_BROKER_MS) {
    tBusqueda = ahora;
    if (buscarBroker()) {
      esp_mqtt_client_set_uri(luz.mqtt, brokerUri);
      if (USAR_MQ2 && humo.mqtt != nullptr) esp_mqtt_client_set_uri(humo.mqtt, brokerUri);
      luz.tReintento = ahora;      // reintenta ya con la dirección nueva
      luz.espera = ESPERA_MIN_MS;
    }
  }

  if (luz.mqtt == nullptr && WiFi.status() == WL_CONNECTED &&
      (tBusqueda == 0 || ahora - tBusqueda >= 30000)) {
    tBusqueda = ahora;
    tBrokerVisto = ahora;
    if (buscarBroker()) {          // sin broker: lo intenta otra vez en 30 s; mientras, sigue midiendo
      iniciarMqtt(luz);
      if (USAR_MQ2) iniciarMqtt(humo);
    }
  }

  // 1 · Lectura de los dos sensores cada 5 s; el sensado nunca se detiene.
  if (primeraLectura || ahora - tLectura >= PERIODO_MS) {
    primeraLectura = false;
    tLectura = ahora;
    uint32_t ts = ahoraUnix();
    ultimaLuzAdc = leerPromedio16(PIN_LDR);
    hayDatoInflux = true;
    registrar(luz, ultimaLuzAdc, false, ts);
    if (USAR_MQ2) {
      ultimoHumoAdc = leerPromedio16(PIN_MQ2);
      registrar(humo, ultimoHumoAdc, ahora < CALENTAMIENTO_MS, ts);
    }
  }

  // InfluxDB Cloud: independiente de MQTT; si falla, MQTT y el Edge siguen igual.
  bool wifiOk = WiFi.status() == WL_CONNECTED;
  if (!influxPreparado && wifiOk && ahoraUnix() != 0) prepararInflux();
  if (influxPreparado && hayDatoInflux && wifiOk && ahora - tInflux >= PERIODO_INFLUX_MS) {
    tInflux = ahora;
    escribirInflux(ahoraUnix());
  }

  // 2 a 4 · Cada nodo maneja su propia conexión y sus lecturas pendientes.
  atender(luz, ahora);
  if (USAR_MQ2) atender(humo, ahora);

  // LED: fijo con los nodos activos conectados, parpadea si solo uno, apagado si ninguno.
  if (luz.conectado && (humo.conectado || !USAR_MQ2)) digitalWrite(PIN_LED, HIGH);
  else if (luz.conectado || humo.conectado) digitalWrite(PIN_LED, (ahora / 250) % 2);
  else digitalWrite(PIN_LED, LOW);
}
