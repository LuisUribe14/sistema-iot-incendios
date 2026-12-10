// Convierte la respuesta CSV de InfluxDB en series para el tablero.
// Cada serie: [[segundos Unix, valor], ...] ordenada por tiempo.
const series = { temperatura: [], humedad: [], luz: [] };
let error = null;
if (msg.statusCode !== 200) {
    error = 'InfluxDB respondió ' + msg.statusCode + (typeof msg.payload === 'string' ? ': ' + msg.payload.slice(0, 160) : '');
} else {
    let idx = null;
    for (const linea of String(msg.payload).split(/\r?\n/)) {
        if (!linea.trim()) { idx = null; continue; }          // una tabla nueva empieza tras una línea vacía
        const c = linea.split(',');
        if (idx === null || c.includes('_time')) {            // encabezado de la tabla
            idx = { t: c.indexOf('_time'), v: c.indexOf('_value'), s: c.indexOf('senal') };
            continue;
        }
        const s = c[idx.s], v = parseFloat(c[idx.v]), t = Date.parse(c[idx.t]) / 1000;
        if (series[s] && isFinite(v) && isFinite(t)) series[s].push([t, Math.round(v * 100) / 100]);
    }
    for (const k of Object.keys(series)) series[k].sort((a, b) => a[0] - b[0]);
}
msg.topic = 'influx/historial';
msg.payload = { series, rango: msg.rango, ventana: msg.ventana, bucket: msg.bucket, ts: Date.now() / 1000, error,
                puntos: Object.values(series).reduce((a, s) => a + s.length, 0) };
return msg;
