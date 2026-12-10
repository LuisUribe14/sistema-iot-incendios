﻿// Junta en un solo mensaje todo lo que muestra el panel.
// Entradas (todas por RabbitMQ, complemento MQTT): incendios/edge/estado, estadisticas,
// kpi_humo, kpi_temperatura y kpi_luz; incendios/conexion/<nodo>; un pulso cada 1 s;
// y las series de InfluxDB (topic influx/historial) cada 15 s.
// El panel no calcula los KPI: solo muestra lo que publica el Edge.
const ahora = Date.now() / 1000;
const st = context.get('st') || { estado: null, stats: null, nodos: {}, eventos: [],
                                  historia: { luz: [], temperatura: [], humo: [], humedad: [] }, clave: null };
st.historia.humedad = st.historia.humedad || [];
st.historia.kpiHumo = st.historia.kpiHumo || [];
st.historia.kpiTemp = st.historia.kpiTemp || [];
const t = msg.topic || '';
const p = msg.payload;

const NOMBRES = { esp32_1: 'ESP32-1 · temperatura y humedad', esp32_2: 'ESP32-2 · humo',
                  esp32_3: 'ESP32-3 · luz', edge: 'Edge (Python)' };
const SENAL_DE_NODO = { esp32_1: 'temperatura', esp32_2: 'humo', esp32_3: 'luz' };
const TEXTO_ESTADO = { normal: 'NORMAL', prealarma: 'PREALARMA', alarma: 'ALARMA', sin_datos: 'SIN DATOS' };

function agregar(serie, ts, v, alerta) {
    if (!ts || typeof v !== 'number') return;
    const ultimo = serie[serie.length - 1];
    if (!ultimo || ultimo.t !== ts) serie.push({ t: ts, v, a: !!alerta });
}

function evento(nivel, texto) {
    st.eventos.unshift({ t: ahora, nivel, texto });
    st.eventos = st.eventos.slice(0, 12);
}

if (t === 'incendios/edge/estado' && p && typeof p === 'object') {
    st.estado = p;
    const pps = p.puntos_por_senal || {};
    agregar(st.historia.luz, p.luz_ts, p.luz_pct, p.luz_anomala);
    agregar(st.historia.temperatura, p.temp_ts, p.temp_c, (pps.temperatura || 0) > 0);
    agregar(st.historia.humedad, p.humedad_ts, p.humedad_pct, false);
    agregar(st.historia.humo, p.humo_ts, p.humo_aumento_pct, (pps.humo || 0) > 0);
    st.historia.humoAdc = st.historia.humoAdc || [];
    agregar(st.historia.humoAdc, p.humo_ts, p.humo_adc, (pps.humo || 0) > 0);

    // Registro de eventos: cada cambio de estado o de señales faltantes.
    const clave = p.estado + '|' + p.puntos + '|' + (p.faltantes || []).join(',');
    if (clave !== st.clave) {
        const causas = Object.keys(pps).filter(k => pps[k] > 0).map(k => k + ' +' + pps[k]);
        let texto = 'Estado → ' + (TEXTO_ESTADO[p.estado] || p.estado) + ' (' + p.puntos + ' pts)';
        if (causas.length) texto += ' · ' + causas.join(', ');
        if ((p.faltantes || []).length) texto += ' · faltan: ' + p.faltantes.join(', ');
        if (st.clave !== null) evento(p.estado, texto);
        st.clave = clave;
    }
} else if (t === 'incendios/edge/estadisticas' && p && typeof p === 'object') {
    st.stats = p;
} else if (t === 'incendios/edge/kpi_humo' && p && typeof p === 'object') {
    const antes = st.kpiHumo && st.kpiHumo.situacion === 'ok' ? st.kpiHumo.rango : null;
    st.kpiHumo = p;
    if (p.situacion === 'ok') {
        agregar(st.historia.kpiHumo, p.ts_dato, p.valor_pct, p.puntos > 0);
        const NOMBRE_RANGO = { normal: 'sin humo', leve: 'humo leve', denso: 'humo denso' };
        if (antes !== null && antes !== p.rango) {
            evento(p.rango === 'denso' ? 'alarma' : p.rango === 'leve' ? 'prealarma' : 'normal',
                   'KPI humo → ' + NOMBRE_RANGO[p.rango] + ' (' + p.valor_pct + ' %)');
        }
    }
} else if (t === 'incendios/edge/kpi_luz' && p && typeof p === 'object') {
    const antes = st.kpiLuz && st.kpiLuz.situacion === 'ok' ? !!st.kpiLuz.anomala : null;
    st.kpiLuz = p;
    st.historia.kpiLuz = st.historia.kpiLuz || [];
    if (p.situacion === 'ok') {
        agregar(st.historia.kpiLuz, p.ts_dato, Math.max(0, p.valor_pts), p.anomala);
        if (antes !== null && antes !== !!p.anomala) {
            const MOTIVO = { subida: 'subida brusca', nivel_alto: 'nivel alto', ambas: 'subida brusca y nivel alto' };
            evento(p.anomala ? 'prealarma' : 'normal',
                   'KPI luz → ' + (p.anomala ? 'anómala, ' + MOTIVO[p.motivo] : 'normal') + ' (' + p.valor_pts.toFixed(1) + ' pts)');
        }
    }
} else if (t === 'incendios/edge/kpi_temperatura' && p && typeof p === 'object') {
    const antes = st.kpiTemp ? !!st.kpiTemp.alerta : null;
    st.kpiTemp = p;
    if (p.situacion === 'ok') agregar(st.historia.kpiTemp, p.ts_dato, p.valor_c_min, p.alerta);
    if (antes !== null && antes !== !!p.alerta) {
        evento(p.alerta ? 'prealarma' : 'normal',
               'KPI temperatura → ' + (p.alerta ? 'calentamiento rápido' : 'por debajo del umbral') +
               (typeof p.valor_c_min === 'number' ? ' (' + p.valor_c_min.toFixed(1) + ' °C/min)' : ''));
    }
} else if (t === 'influx/historial' && p && typeof p === 'object') {
    // Series consultadas a InfluxDB (base de datos de serie de tiempo).
    st.influx = p;
} else if (t.startsWith('incendios/conexion/') && p && typeof p === 'object') {
    const nodo = t.split('/').pop();
    const antes = st.nodos[nodo] ? st.nodos[nodo].conexion : null;
    st.nodos[nodo] = { conexion: p.conexion, desde: ahora };
    if (antes !== null && antes !== p.conexion) {
        evento(p.conexion === 'online' ? 'conexion' : 'desconexion',
               (NOMBRES[nodo] || nodo) + (p.conexion === 'online' ? ' en línea' : ' fuera de línea'));
    }
}

// Las gráficas muestran los últimos 10 min.
for (const k of Object.keys(st.historia)) st.historia[k] = st.historia[k].filter(h => h.t >= ahora - 600);
context.set('st', st);

const edad = ts => (ts ? Math.max(0, Math.round(ahora - ts)) : null);
const e = st.estado;
const ultimoDato = { esp32_1: e && e.temp_ts, esp32_2: e && e.humo_ts, esp32_3: e && e.luz_ts, edge: e && e.ts };
const integ = (st.stats && st.stats.integridad) || {};
const nodos = ['esp32_1', 'esp32_1_humedad', 'esp32_2', 'esp32_3', 'edge'].map(n => {
    if (n === 'esp32_1_humedad') {
        const info = st.nodos.esp32_1;
        const i = integ.humedad;
        return { id: n, nombre: 'ESP32-1 · humedad (misma placa)', conexion: info ? info.conexion : 'sin registro',
                 edad: edad(e && e.humedad_ts), perdidas: i ? i.perdidas : null, duplicadas: i ? i.duplicadas : null };
    }
    const info = st.nodos[n];
    const i = integ[SENAL_DE_NODO[n]];
    return {
        id: n,
        nombre: NOMBRES[n],
        conexion: info ? info.conexion : 'sin registro',
        edad: edad(ultimoDato[n]),
        perdidas: i ? i.perdidas : null,
        duplicadas: i ? i.duplicadas : null,
    };
});

// El estado deja de ser vigente si el Edge está desconectado.
const edge = st.nodos.edge;
const vigente = !!e && edad(e.ts) <= 15 && !(edge && edge.conexion === 'offline');

const kh = st.kpiHumo || null;
const kt = st.kpiTemp || null;
const kl = st.kpiLuz || null;
msg.payload = { ahora, estado: e, stats: st.stats, historia: st.historia, nodos, eventos: st.eventos,
                kpiHumo: kh, kpiTemp: kt, kpiLuz: kl, influx: st.influx || null,
                edadInflux: st.influx ? edad(st.influx.ts) : null,
                edadKpiLuz: kl ? edad(kl.ts) : null, edadKpiLuzDato: kl ? edad(kl.ts_dato) : null,
                edadKpiHumo: kh ? edad(kh.ts) : null, edadKpiHumoDato: kh ? edad(kh.ts_dato) : null,
                edadKpiTemp: kt ? edad(kt.ts) : null, edadKpiTempDato: kt ? edad(kt.ts_dato) : null,
                vigente, edadEstado: e ? edad(e.ts) : null, edadLuz: e ? edad(e.luz_ts) : null,
                edadTemp: e ? edad(e.temp_ts) : null, edadHumedad: e ? edad(e.humedad_ts) : null, edadHumo: e ? edad(e.humo_ts) : null };
return msg;


