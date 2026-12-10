# Sistema IoT de monitoreo de variables relacionadas con incendios

Prototipo académico colaborativo que integra sensores ESP32, mensajería MQTT, procesamiento en el borde y un tablero para observar estados e históricos. El sistema contempla temperatura, humedad, humo y luz; mi trabajo principal con hardware fue el nodo de temperatura y humedad.

## Arquitectura

![Diagrama de despliegue del detector de incendios, realizado con StarUML](docs/diagrama_despliegue_staruml.png)

El sistema también incluye simuladores para probar la mensajería y el flujo de datos sin depender siempre de las placas físicas. El diagrama documenta el diseño de despliegue; en la versión de firmware incluida, la señal de humo se valida con simulación y no con el MQ-2 físico. El nodo de temperatura y humedad fue mi principal trabajo con sensores.

## Mi participación

- Diseñé gran parte de la arquitectura y la organización de los componentes.
- Trabajé principalmente con el nodo ESP32 de temperatura y humedad: lectura de sensores y publicación de datos mediante MQTT.
- Colaboré en la integración del flujo entre los dispositivos, el servicio Edge y el tablero.

## Tecnologías

**IoT, firmware y modelado:** ESP32, Arduino/C++, sensores NTC y DHT11, MQTT, UML y StarUML.

**Procesamiento y mensajería:** Python, paho-mqtt, RabbitMQ, Mosquitto.

**Visualización y datos:** Node-RED, Vue.js, InfluxDB Cloud, Flux.

## Estructura

- `esp32_1_temperatura_mqtt/`: firmware del nodo de temperatura y humedad.
- `esp32_luz_humo_mqtt/`: firmware del nodo de luz y humo.
- `edge/`: procesamiento de eventos, cálculo de estados y avisos opcionales.
- `dashboard/`: flujo de Node-RED y componentes del tablero.
- `simulador/`: nodos simulados para pruebas de integración.
- `broker/`, `rabbitmq/`, `influxdb/`: utilidades y archivos de apoyo.

## Configuración local

Este repositorio no contiene contraseñas, tokens, cuentas de correo ni credenciales de Node-RED. Antes de ejecutar componentes que dependan de servicios externos, crea copias locales de los archivos `*.example.*`, completa tus datos y conserva los archivos reales fuera de Git.

1. Copia `broker/usuarios_mqtt.example.json` como `broker/usuarios_mqtt.json` y configura las cuentas del broker.
2. Si usarás InfluxDB Cloud, copia `influxdb/cloud_config.example.json` como `influxdb/cloud_config.json` y completa organización, bucket y tokens.
3. Para las placas, copia los archivos `secretos.h.example` e `influx_secretos.h.example` con los nombres que espera cada firmware y agrega tus credenciales locales.
4. Para el servicio Edge, instala la dependencia con `pip install -r requirements.txt` y configura los servicios y usuarios MQTT.
5. Para el flujo de Node-RED, configura localmente la variable `INFLUX_TOKEN_LECTURA` y el endpoint de InfluxDB antes de desplegar; el export no debe contener tokens reales.
6. Para habilitar alertas de correo, define la variable de entorno `SMTP_APP_PASSWORD` en el servicio Edge.
7. Importa `dashboard/flows.json` en una instancia local de Node-RED y configura las credenciales requeridas desde esa instancia.

Los valores de red, umbrales y servicios deben adaptarse a cada instalación. Las credenciales reales y los datos de usuarios se excluyeron deliberadamente de esta copia pública.

## Estado

Prototipo funcional preparado para demostración académica e integración de componentes IoT. El despliegue depende de configurar los servicios, credenciales y placas disponibles en el entorno local.
