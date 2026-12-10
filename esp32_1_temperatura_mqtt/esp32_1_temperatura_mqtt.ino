/*
  ESP32-1 + DHT11. Detector de incendios, prototipo academico.
  Arduino ESP32 3.x; DHT sensor library y Adafruit Unified Sensor.
  S/DATA -> GPIO4, VCC -> 3V3, GND -> GND.
  Temperatura por MQTT QoS 1, sin retain. Conexion con LWT retenida.
  Temperatura y humedad se publican en topicos separados para el Edge.
  El buffer RAM conserva 360 lecturas: 30 min a intervalos de 5 s.
  Un reinicio borra ese buffer y, si se llena, sobrescribe la mas antigua.
  Ademas escribe en InfluxDB Cloud cada 10 s (Practica 05): datos en influx_secretos.h.
  Compilar con Tools > Partition Scheme > "Huge APP (3MB No OTA/1MB SPIFFS)".
*/
#include <WiFi.h>
#include <DHT.h>
#include <time.h>
#include "mqtt_client.h"
#include "secretos.h"
// InfluxDB Cloud (Práctica 05): biblioteca "ESP8266 Influxdb" de Tobias Schürg.
#include <InfluxDbClient.h>
#include <InfluxDbCloud.h>
#include "influx_secretos.h"   // INFLUXDB_URL, INFLUXDB_TOKEN, INFLUXDB_ORG, INFLUXDB_BUCKET

const char *BROKER_URI = "mqtt://192.168.1.100:1884";
const char *CLIENT_ID = "esp32_1";
const char *TOPICO_TEMP = "incendios/cocina/temperatura";
const char *TOPICO_HUMEDAD = "incendios/cocina/humedad";
const char *TOPICO_CONEXION = "incendios/conexion/esp32_1";
const char *MSG_ONLINE = "{\"nodo\":\"esp32_1\",\"conexion\":\"online\"}";
const char *MSG_OFFLINE = "{\"nodo\":\"esp32_1\",\"conexion\":\"offline\"}";
const unsigned long PERIODO_MS = 5000;
const unsigned long ESPERA_MIN_MS = 1000;
const unsigned long ESPERA_MAX_MS = 30000;
const int PIN_DHT = 4;
const int PIN_LED = 2;
const int CAPACIDAD_BUFER = 360;
const time_t TS_MINIMO_VALIDO = 1700000000;

DHT dht(PIN_DHT, DHT11);
struct Lectura {
  float temperatura;
  float humedad;
  bool temperaturaEncolada;
  uint32_t secuencia;
  uint32_t ts;
};
Lectura bufer[CAPACIDAD_BUFER];
int buferInicio = 0;
int buferCantidad = 0;
uint32_t descartadasPorBufer = 0;
uint32_t secuencia = 0;
unsigned long tLectura = 0;
unsigned long tReenvio = 0;
unsigned long tReintento = 0;
unsigned long espera = ESPERA_MIN_MS;
bool wifiAnterior = false;
bool horaAnunciada = false;
esp_mqtt_client_handle_t mqtt = nullptr;
volatile bool mqttConectado = false;
volatile bool anunciarOnline = false;

// ---------- InfluxDB Cloud ----------
// Cada 10 s escribe la última lectura válida en la medición "detector_incendios",
// con las etiquetas device, SSID y zona, como en la práctica. Si no hay red, la
// biblioteca guarda hasta 30 puntos y los reintenta.
InfluxDBClient influx(INFLUXDB_URL, INFLUXDB_ORG, INFLUXDB_BUCKET, INFLUXDB_TOKEN, InfluxDbCloud2CACert);
Point puntoInflux("detector_incendios");
const unsigned long PERIODO_INFLUX_MS = 10000;
unsigned long tInflux = 0;
bool influxPreparado = false;
bool hayDatoInflux = false;
float ultimaTemperatura = 0, ultimaHumedad = 0;

void prepararInflux() {   // una vez, cuando ya hay Wi-Fi y hora NTP (TLS la necesita)
  influxPreparado = true;
  influx.setWriteOptions(WriteOptions().writePrecision(WritePrecision::S).bufferSize(30));
  influx.setHTTPOptions(HTTPOptions().httpReadTimeout(5000));
  puntoInflux.addTag("device", "ESP32-1");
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
  puntoInflux.addField("temperatura", ultimaTemperatura);
  puntoInflux.addField("humedad", ultimaHumedad);
  puntoInflux.addField("rssi", WiFi.RSSI());
  if (ts != 0) puntoInflux.setTime((unsigned long long)ts);
  Serial.print("[InfluxDB] Escribiendo: ");
  Serial.println(influx.pointToLineProtocol(puntoInflux));
  if (!influx.writePoint(puntoInflux)) {
    Serial.print("[InfluxDB] Fallo al escribir: ");
    Serial.println(influx.getLastErrorMessage());
  }
}

void guardarLectura(const Lectura &lectura) {
  if (buferCantidad == CAPACIDAD_BUFER) {
    buferInicio = (buferInicio + 1) % CAPACIDAD_BUFER;
    buferCantidad--;
    descartadasPorBufer++;
    Serial.printf("[aviso] Buffer lleno; descartadas: %lu\n",
                  (unsigned long)descartadasPorBufer);
  }
  bufer[(buferInicio + buferCantidad) % CAPACIDAD_BUFER] = lectura;
  buferCantidad++;
}

void eventoMqtt(void *, esp_event_base_t, int32_t id, void *) {
  switch ((esp_mqtt_event_id_t)id) {
    case MQTT_EVENT_CONNECTED:
      mqttConectado = true;
      anunciarOnline = true;
      break;
    case MQTT_EVENT_DISCONNECTED:
      mqttConectado = false;
      break;
    default:
      break;
  }
}

void iniciarMqtt() {
  esp_mqtt_client_config_t cfg = {};
  cfg.broker.address.uri = BROKER_URI;
  cfg.credentials.client_id = CLIENT_ID;
  cfg.credentials.username = MQTT_USUARIO;
  cfg.credentials.authentication.password = MQTT_CONTRASENA;
  cfg.session.protocol_ver = MQTT_PROTOCOL_V_3_1_1;
  cfg.session.keepalive = 15;
  cfg.session.last_will.topic = TOPICO_CONEXION;
  cfg.session.last_will.msg = MSG_OFFLINE;
  cfg.session.last_will.qos = 1;
  cfg.session.last_will.retain = 1;
  cfg.network.disable_auto_reconnect = true;
  mqtt = esp_mqtt_client_init(&cfg);
  if (mqtt == nullptr) {
    Serial.println("[error] No se pudo crear el cliente MQTT. Pulsa EN para reintentar.");
    return;
  }
  esp_mqtt_client_register_event(mqtt, MQTT_EVENT_ANY, eventoMqtt, nullptr);
  esp_mqtt_client_start(mqtt);
  tReintento = millis() + espera;
  Serial.printf("[MQTT] Conectando a %s\n", BROKER_URI);
}

// Mantiene el progreso de cada par: si falla la segunda cola, no repite
// innecesariamente la primera. Los duplicados de QoS 1 los trata el Edge.
bool encolarValor(const char *topico, float valor, const char *unidad,
                  const Lectura &lectura, bool diferido) {
  char json[192];
  snprintf(json, sizeof(json),
           "{\"dispositivo\":\"esp32_1\",\"valor\":%.2f,\"unidad\":\"%s\","
           "\"secuencia\":%lu,\"ts\":%lu,\"diferido\":%s}",
           valor, unidad, (unsigned long)lectura.secuencia,
           (unsigned long)lectura.ts, diferido ? "true" : "false");
  int id = esp_mqtt_client_enqueue(mqtt, topico, json, 0, 1, 0, true);
  if (id < 0) return false;
  Serial.printf("[%s] %s %s\n", diferido ? "MQTT diferida" : "MQTT en vivo", topico, json);
  return true;
}

bool publicarLectura(Lectura &lectura, bool diferido) {
  if (!lectura.temperaturaEncolada) {
    if (!encolarValor(TOPICO_TEMP, lectura.temperatura, "celsius", lectura, diferido)) return false;
    lectura.temperaturaEncolada = true;
  }
  return encolarValor(TOPICO_HUMEDAD, lectura.humedad, "porcentaje_hr", lectura, diferido);
}

uint32_t ahoraUnix() {
  time_t t = time(nullptr);
  return t >= TS_MINIMO_VALIDO ? (uint32_t)t : 0;
}

void setup() {
  Serial.begin(115200);
  delay(500);
  pinMode(PIN_LED, OUTPUT);
  digitalWrite(PIN_LED, LOW);
  dht.begin();
  Serial.println("\n# ESP32-1 DHT11 en GPIO4");
  Serial.printf("# Wi-Fi: %s\n# Broker: %s\n", WIFI_SSID, BROKER_URI);
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  configTime(0, 0, "pool.ntp.org", "time.google.com");
  tLectura = millis();  // Dar tiempo al DHT11 antes de la primera lectura.
}

void loop() {
  unsigned long ahora = millis();
  bool wifiAhora = WiFi.status() == WL_CONNECTED;
  if (wifiAhora != wifiAnterior) {
    wifiAnterior = wifiAhora;
    if (wifiAhora) {
      Serial.print("[Wi-Fi] Conectado. IP ESP32: ");
      Serial.println(WiFi.localIP());
      configTime(0, 0, "pool.ntp.org", "time.google.com");
    } else Serial.println("[Wi-Fi] Sin conexion; guardando lecturas.");
  }
  if (mqtt == nullptr && wifiAhora) iniciarMqtt();

  if (!horaAnunciada && ahoraUnix() != 0) {
    horaAnunciada = true;
    Serial.println("[hora] Reloj sincronizado por NTP.");
  }
  if (anunciarOnline && mqttConectado) {
    int id = esp_mqtt_client_enqueue(mqtt, TOPICO_CONEXION, MSG_ONLINE, 0, 1, 1, true);
    if (id >= 0) {
      anunciarOnline = false;
      espera = ESPERA_MIN_MS;
      Serial.println("[MQTT] Conectado al broker.");
    }
  }

  if (ahora - tLectura >= PERIODO_MS) {
    tLectura = ahora;
    float humedad = dht.readHumidity();
    float temperatura = dht.readTemperature();
    if (isnan(temperatura) || isnan(humedad) || humedad < 0 || humedad > 100) {
      Serial.println("[DHT11] Lectura invalida; se omite el par de temperatura y humedad.");
    } else {
      Serial.printf("Temperatura: %.2f C | Humedad: %.2f %%\n", temperatura, humedad);
      ultimaTemperatura = temperatura;
      ultimaHumedad = humedad;
      hayDatoInflux = true;
      Lectura lectura = { temperatura, humedad, false, ++secuencia, ahoraUnix() };
      if (lectura.ts == 0) Serial.println("[hora] Sin NTP: ts=0; no representa una hora real.");
      if (!mqttConectado || buferCantidad > 0 || !publicarLectura(lectura, false)) {
        guardarLectura(lectura);
        Serial.printf("[buffer] %d lecturas pendientes.\n", buferCantidad);
      }
    }
  }

  if (mqtt != nullptr && !mqttConectado && (long)(ahora - tReintento) >= 0) {
    if (wifiAhora) {
      Serial.println("[MQTT] Reintentando conexion...");
      esp_mqtt_client_reconnect(mqtt);
    } else Serial.println("[Wi-Fi] Esperando la red de 2.4 GHz...");
    tReintento = ahora + espera;
    espera = min(espera * 2, ESPERA_MAX_MS);
  }

  if (mqttConectado && buferCantidad > 0 && ahora - tReenvio >= 100) {
    tReenvio = ahora;
    if (publicarLectura(bufer[buferInicio], true)) {
      buferInicio = (buferInicio + 1) % CAPACIDAD_BUFER;
      buferCantidad--;
    }
  }
  // InfluxDB Cloud: independiente de MQTT; si falla, MQTT y el Edge siguen igual.
  if (!influxPreparado && wifiAhora && ahoraUnix() != 0) prepararInflux();
  if (influxPreparado && hayDatoInflux && wifiAhora && ahora - tInflux >= PERIODO_INFLUX_MS) {
    tInflux = ahora;
    escribirInflux(ahoraUnix());
  }

  digitalWrite(PIN_LED, mqttConectado ? HIGH : LOW);
  delay(1);
}
