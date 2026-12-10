# Flujo de datos

![Diagrama de despliegue del detector de incendios, realizado con StarUML](diagrama_despliegue_staruml.png)

1. Los nodos ESP32 adquieren variables ambientales y publican lecturas con MQTT.
2. El servicio Edge en Python recibe mensajes, mantiene el estado de los nodos y produce métricas y eventos.
3. RabbitMQ habilita la comunicación MQTT usada por el Edge y el tablero; Mosquitto se conserva para el flujo de los dispositivos.
4. Las series de tiempo se consultan en InfluxDB Cloud y se presentan junto con el estado actual en Node-RED y Vue.
5. Los simuladores permiten verificar la integración cuando no están conectados todos los sensores físicos.

## Aporte personal

Luis participó en el diseño de gran parte de la arquitectura y se enfocó principalmente en el nodo de temperatura y humedad basado en ESP32. El proyecto fue realizado de forma colaborativa.
