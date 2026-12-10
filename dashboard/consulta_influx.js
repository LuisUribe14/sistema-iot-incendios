// Arma la consulta Flux a InfluxDB Cloud con el rango elegido en el tablero.
// Los ESP32 escriben directo en InfluxDB Cloud (Práctica 05): medición "detector_incendios",
// etiquetas device, SSID y zona; campos temperatura y humedad (ESP32-1) y luz (ESP32-3).
// Entradas: el pulso cada 15 s y el selector de rango del tablero (topic "rango").
const RANGOS = { '15m': '10s', '1h': '30s', '6h': '3m', '24h': '10m' };
if (msg.topic === 'rango' && RANGOS[msg.payload]) flow.set('rango', msg.payload);
const rango = flow.get('rango') || '1h';
const ventana = RANGOS[rango];
const bucket = env.get('INFLUX_BUCKET');

const flux = `from(bucket: "${bucket}")
  |> range(start: -${rango})
  |> filter(fn: (r) => r._measurement == "detector_incendios")
  |> filter(fn: (r) => r._field == "temperatura" or r._field == "humedad" or r._field == "luz")
  |> aggregateWindow(every: ${ventana}, fn: mean, createEmpty: false)
  |> map(fn: (r) => ({ r with senal: r._field }))
  |> keep(columns: ["_time", "_value", "senal"])`;

msg.url = env.get('INFLUX_URL') + '/api/v2/query?org=' + encodeURIComponent(env.get('INFLUX_ORG'));
msg.method = 'POST';
msg.headers = {
    'Authorization': 'Token ' + env.get('INFLUX_TOKEN_LECTURA'),
    'Content-Type': 'application/json',
    'Accept': 'application/csv'
};
msg.payload = JSON.stringify({ query: flux, type: 'flux',
                               dialect: { header: true, annotations: [], delimiter: ',' } });
msg.rango = rango;
msg.ventana = ventana;
msg.bucket = bucket;
return msg;
