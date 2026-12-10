<template>
  <div class="dt">
    <section v-if="!p || !e" class="dt-vacio">
      <span class="dt-vacio-punto"></span>
      <div>
        <h2>Esperando al Edge</h2>
        <p>El tablero se llena en cuanto el Edge publique su primer estado en RabbitMQ. Revisa que esté corriendo
          <code>python edge\edge_incendios.py</code> y que el complemento MQTT de RabbitMQ esté habilitado.</p>
      </div>
    </section>

    <template v-else>
      <!-- Estado general -->
      <section class="dt-banda" :class="'dt-b-' + claseEstado" aria-live="polite">
        <div>
          <div class="dt-banda-estado"><span v-if="claseEstado === 'alarma'" class="dt-latido" aria-hidden="true"></span>{{ textoEstado }}</div>
          <p class="dt-banda-detalle">{{ detalleEstado }}</p>
        </div>
        <div class="dt-banda-der">
          <ol class="dt-desglose" aria-label="Puntos por señal">
            <li v-for="sp in desglose" :key="sp.id" :class="{ 'dt-suma': sp.pts > 0 }">
              <span class="dt-desglose-nombre">{{ sp.nombre }}</span>
              <span class="dt-desglose-pts">{{ sp.falta ? 'sin dato' : (sp.pts > 0 ? '+' + sp.pts + ' pts' : '0 pts') }}</span>
            </li>
          </ol>
          <div class="dt-total"><span class="dt-total-num">{{ e.puntos }}</span><span class="dt-total-uni">pts</span></div>
        </div>
      </section>
      <div class="dt-meta">
        <span><span class="dt-led" :class="edgeEnLinea ? 'dt-led-on' : 'dt-led-off'"></span>Edge {{ edgeEnLinea ? 'en línea' : 'fuera de línea' }}</span>
        <span>RabbitMQ · MQTT 1884</span>
        <span>InfluxDB Cloud</span>
        <span>1 pt = prealarma · 2 pts o más = alarma</span>
        <span class="dt-meta-der">Actualizado {{ textoEdad(p.edadEstado) }}</span>
      </div>

      <!-- Indicadores clave -->
      <div class="dt-kpis">
        <section class="dt-panel dt-kpi" :class="{ 'dt-apagado': !kpiTempOk }">
          <header class="dt-cab">
            <h2>Velocidad de aumento de temperatura</h2>
            <span class="dt-etq" :class="kpiTempOk ? (kt.alerta ? 'dt-etq-leve' : 'dt-etq-normal') : 'dt-etq-na'">{{ kpiTempOk ? (kt.alerta ? 'Calentamiento rápido' : 'Bajo el umbral') : 'Sin dato' }}</span>
          </header>
          <div class="dt-kpi-cuerpo">
            <svg viewBox="0 -14 200 134" class="dt-gauge" role="img" :aria-label="'Temperatura actual ' + textoTempGauge">
              <path :d="ag(0, 80, 80)" class="dt-g-fondo" />
              <path :d="ag(0, tempAlta, 80)" class="dt-g-banda dt-gb-ok" />
              <path :d="ag(tempAlta, 80, 80)" class="dt-g-banda dt-gb-denso" />
              <path v-if="tempOk" :d="ag(0, Math.max(0.3, Math.min(80, e.temp_c)), 80)" class="dt-g-valor" :class="e.temp_c >= tempAlta ? 'dt-gv-denso' : (kpiTempOk && kt.alerta ? 'dt-gv-leve' : 'dt-gv-normal')" />
              <text x="100" y="88" text-anchor="middle" class="dt-g-num" :class="{ 'dt-g-chico': !tempOk }">{{ textoTempGauge }}</text>
              <text x="100" y="108" text-anchor="middle" class="dt-g-uni">{{ tempOk ? '°C · temperatura actual' : '' }}</text>
              <text x="20" y="118" text-anchor="middle" class="dt-g-esc">0</text>
              <text x="180" y="118" text-anchor="middle" class="dt-g-esc">80</text>
              <text :x="pg(tempAlta, 80, 98).x" :y="pg(tempAlta, 80, 98).y + 2" text-anchor="middle" class="dt-g-esc">{{ tempAlta }}</text>
            </svg>
            <div class="dt-lado">
              <div class="dt-cifra" :class="{ 'dt-cifra-alerta': kpiTempOk && kt.alerta }">{{ textoKpiTemp }}<span v-if="kpiTempOk"> °C/min</span></div>
              <div class="dt-tendencia" :class="'dt-t-' + (kpiTempOk ? kt.tendencia : 'na')">
                <svg v-if="kpiTempOk" viewBox="0 0 16 16" aria-hidden="true"><path :d="flecha" /></svg>{{ textoTendencia }}
              </div>
              <p class="dt-nota">Pendiente de la recta ajustada a las lecturas de los últimos 60 s. Desde {{ umbralTasa }} °C/min suma 1 punto; desde {{ tempAlta }} °C suma 2.</p>
            </div>
          </div>
          <footer class="dt-pie">{{ kt ? 'ESP32-1 leído ' + textoEdad(p.edadKpiTempDato) + ' · KPI publicado ' + textoEdad(p.edadKpiTemp) : 'Esperando incendios/edge/kpi_temperatura' }}</footer>
        </section>

        <section class="dt-panel dt-kpi" :class="{ 'dt-apagado': !kpiLuzOk }">
          <header class="dt-cab">
            <h2>Subida de iluminación</h2>
            <span class="dt-etq" :class="'dt-etq-' + claseKpiLuz">{{ textoKpiLuzCorto }}</span>
          </header>
          <div class="dt-kpi-cuerpo">
            <svg viewBox="0 -14 200 134" class="dt-gauge" role="img" :aria-label="'Subida de iluminación ' + textoKpiLuzValor">
              <path :d="ag(0, 50, 50)" class="dt-g-fondo" />
              <path :d="ag(0, umbralSubida, 50)" class="dt-g-banda dt-gb-ok" />
              <path :d="ag(umbralSubida, 50, 50)" class="dt-g-banda dt-gb-leve" />
              <path v-if="kpiLuzOk" :d="ag(0, Math.max(0.2, Math.min(50, kl.valor_pts)), 50)" class="dt-g-valor" :class="kl.anomala ? 'dt-gv-leve' : 'dt-gv-normal'" />
              <text x="100" y="88" text-anchor="middle" class="dt-g-num" :class="{ 'dt-g-chico': !kpiLuzOk }">{{ textoKpiLuzValor }}</text>
              <text x="100" y="108" text-anchor="middle" class="dt-g-uni">{{ kpiLuzOk ? 'pts sobre 60 s' : '' }}</text>
              <text x="20" y="118" text-anchor="middle" class="dt-g-esc">0</text>
              <text x="180" y="118" text-anchor="middle" class="dt-g-esc">50</text>
              <text :x="pg(umbralSubida, 50, 98).x" :y="pg(umbralSubida, 50, 98).y" text-anchor="middle" class="dt-g-esc">{{ umbralSubida }}</text>
            </svg>
            <div class="dt-lado">
              <dl class="dt-datos">
                <div><dt>I</dt><dd>{{ kl && typeof kl.i_pct === 'number' ? kl.i_pct.toFixed(1) + ' %' : '—' }}</dd><small>iluminación actual</small></div>
                <div><dt>Ī</dt><dd>{{ kl && typeof kl.i_promedio_pct === 'number' ? kl.i_promedio_pct.toFixed(1) + ' %' : '—' }}</dd><small>promedio de 60 s</small></div>
                <div><dt>S</dt><dd>{{ kpiLuzOk ? signo(kl.valor_pts) : '—' }}</dd><small>S = I − Ī</small></div>
              </dl>
              <p class="dt-nota">{{ textoKpiLuz }}</p>
            </div>
          </div>
          <footer class="dt-pie">{{ kl ? 'ESP32-3 leído ' + textoEdad(p.edadKpiLuzDato) + ' · KPI publicado ' + textoEdad(p.edadKpiLuz) : 'Esperando incendios/edge/kpi_luz' }}</footer>
        </section>
      </div>

      <!-- Serie de tiempo desde InfluxDB -->
      <section class="dt-panel dt-hist">
        <header class="dt-hist-cab">
          <div>
            <h2>Historial · InfluxDB Cloud</h2>
            <p class="dt-nota">Lo que escriben los ESP32 en el bucket <code>{{ hx && hx.bucket ? hx.bucket : 'InfluxDB' }}</code>, consultado con Flux: promedio cada {{ ventanaTxt }}.</p>
          </div>
          <div class="dt-rangos" role="group" aria-label="Rango de tiempo">
            <button v-for="r in rangos" :key="r.id" type="button" :class="{ 'dt-activo': rangoActual === r.id }" :aria-pressed="rangoActual === r.id" @click="elegirRango(r.id)">{{ r.txt }}</button>
          </div>
        </header>

        <p v-if="hx && hx.error" class="dt-error">No se pudo consultar InfluxDB: {{ hx.error }}</p>
        <p v-else-if="!hx" class="dt-nota dt-cargando">Consultando InfluxDB…</p>

        <div v-if="hx" class="dt-series" @mouseleave="cursor = null">
          <div v-for="s in seriesHist" :key="s.id" class="dt-serie">
            <div class="dt-serie-info">
              <div class="dt-serie-nombre">{{ s.nombre }}</div>
              <div class="dt-serie-valor">{{ s.valorCursor !== null ? s.valorCursor : s.ultimo }}<span>{{ s.unidad }}</span></div>
              <div class="dt-serie-rango">{{ cursor !== null ? horaCorta(cursor) : 'mín. ' + s.minimo + ' · máx. ' + s.maximo }}</div>
            </div>
            <svg viewBox="0 0 1000 132" class="dt-serie-svg" preserveAspectRatio="none" role="img" :aria-label="s.nombre + ' en InfluxDB'" @mousemove="mover($event)">
              <line v-for="tk in ticks" :key="s.id + 'g' + tk" :x1="Xh(tk)" :x2="Xh(tk)" y1="6" y2="126" class="dt-rejilla" vector-effect="non-scaling-stroke" />
              <line v-if="s.umbral !== null" x1="0" x2="1000" :y1="Yh(s.umbral, s)" :y2="Yh(s.umbral, s)" class="dt-umbral" :class="'dt-u-' + s.claseUmbral" vector-effect="non-scaling-stroke" />
              <path v-if="s.area" :d="s.area" class="dt-area" :class="'dt-area-' + s.id" />
              <polyline v-for="(seg, i) in s.segs" :key="s.id + 's' + i" :points="seg" class="dt-linea" :class="'dt-l-' + s.id" vector-effect="non-scaling-stroke" />
              <line v-if="cursor !== null" :x1="Xh(cursor)" :x2="Xh(cursor)" y1="0" y2="132" class="dt-cursor" vector-effect="non-scaling-stroke" />
            </svg>
            <div class="dt-serie-esc">
              <span :style="{ top: pctY(s.ymax, s) }">{{ s.ymax }}</span>
              <span v-if="s.umbral !== null" class="dt-u-txt" :class="'dt-ut-' + s.claseUmbral" :style="{ top: pctY(s.umbral, s) }">{{ s.txtUmbral }}</span>
              <span :style="{ top: pctY(s.ymin, s) }">{{ s.ymin }}</span>
            </div>
          </div>
          <div class="dt-eje-t">
            <span v-for="tk in ticks" :key="'tk' + tk" :style="{ left: (Xh(tk) / 10) + '%' }">{{ horaCorta(tk) }}</span>
          </div>
        </div>
        <footer v-if="hx" class="dt-pie">{{ hx.puntos }} puntos · consultado {{ textoEdad(p.edadInflux) }} · se actualiza cada 15 s · las líneas se cortan donde no hubo datos</footer>
      </section>
    </template>
  </div>
</template>

<script>
export default {
  data () {
    return { rangoLocal: null, cursor: null,
             rangos: [{ id: '15m', txt: '15 min' }, { id: '1h', txt: '1 h' }, { id: '6h', txt: '6 h' }, { id: '24h', txt: '24 h' }] }
  },
  computed: {
    p () { return this.msg && this.msg.payload && this.msg.payload.ahora ? this.msg.payload : null },
    e () { return this.p ? this.p.estado : null },
    u () { return Object.assign({ luz_alta_pct: 90, temp_alta_c: 57, temp_tasa_c_min: 8.3 }, (this.e && this.e.umbrales) || {}) },
    claseEstado () {
      if (!this.p.vigente) return 'novigente'
      return { normal: 'normal', prealarma: 'prealarma', alarma: 'alarma' }[this.e.estado] || 'sindatos'
    },
    textoEstado () {
      if (!this.p.vigente) return 'Estado no vigente'
      return { normal: 'Normal', prealarma: 'Prealarma', alarma: 'Alarma', sin_datos: 'Sin datos' }[this.e.estado] || this.e.estado
    },
    detalleEstado () {
      if (!this.p.vigente) return 'El Edge no está publicando; se muestra el último estado conocido.'
      const falt = this.e.faltantes || []
      if (this.e.estado === 'alarma') return 'Dos o más puntos: posible incendio. Revisa la cocina.'
      if (this.e.estado === 'prealarma') return 'Una señal salió de lo normal. Vigila la cocina.'
      if (falt.length) return 'Faltan datos de ' + falt.join(', ') + '.'
      return 'Las señales están dentro de lo esperado.'
    },
    desglose () {
      const pps = this.e.puntos_por_senal || {}
      const falt = this.e.faltantes || []
      return [['temperatura', 'Temperatura'], ['luz', 'Luz'], ['humo', 'Humo']]
        .filter(([id]) => id !== 'humo' || (pps.humo || 0) > 0)
        .map(([id, nombre]) => ({ id, nombre, pts: pps[id] || 0, falta: falt.includes(id) }))
    },
    edgeEnLinea () {
      const n = (this.p.nodos || []).find(x => x.id === 'edge')
      return this.p.vigente && !(n && n.conexion === 'offline')
    },
    kt () { return this.p.kpiTemp },
    kl () { return this.p.kpiLuz },
    kpiTempOk () { return !!this.kt && this.kt.situacion === 'ok' && typeof this.kt.valor_c_min === 'number' && this.p.vigente },
    kpiLuzOk () { return !!this.kl && this.kl.situacion === 'ok' && typeof this.kl.valor_pts === 'number' && this.p.vigente },
    tempAlta () { return this.u.temp_alta_c },
    umbralTasa () { return this.kt ? this.kt.umbral_c_min : 8.3 },
    umbralSubida () { return this.kl ? this.kl.umbral_subida_pts : 25 },
    umbralNivel () { return this.kl ? this.kl.umbral_nivel_pct : 90 },
    tempOk () { return typeof this.e.temp_c === 'number' && this.p.vigente && !(this.e.faltantes || []).includes('temperatura') },
    textoTempGauge () { return this.tempOk ? this.e.temp_c.toFixed(1) : 'Sin dato' },
    textoKpiTemp () {
      if (!this.kpiTempOk) return 'Sin dato'
      const v = this.kt.valor_c_min
      return (v >= 0 ? '+' : '−') + Math.abs(v).toFixed(1)
    },
    textoTendencia () {
      if (!this.kt || !this.p.vigente) return 'El Edge no está publicando'
      if (this.kt.situacion === 'sin_dato') return 'Más de 15 s sin lecturas del ESP32-1'
      if (this.kt.situacion === 'insuficiente') return 'Faltan muestras: 3 en al menos 10 s'
      return { aumento: 'Se está calentando', estable: 'Estable', enfriamiento: 'Se está enfriando' }[this.kt.tendencia] || ''
    },
    flecha () {
      const t = this.kt && this.kt.tendencia
      return t === 'aumento' ? 'M3 11 L8 5 L13 11' : t === 'enfriamiento' ? 'M3 5 L8 11 L13 5' : 'M2 8 L14 8'
    },
    textoKpiLuzValor () { return this.kpiLuzOk ? Math.max(0, this.kl.valor_pts).toFixed(1) : 'Sin dato' },
    claseKpiLuz () { return !this.kpiLuzOk ? 'na' : (this.kl.anomala ? 'leve' : 'normal') },
    textoKpiLuzCorto () {
      if (!this.kpiLuzOk) return 'Sin dato'
      return { normal: 'Normal', subida: 'Subida brusca', nivel_alto: 'Nivel alto', ambas: 'Subida y nivel alto' }[this.kl.motivo] || 'Normal'
    },
    textoKpiLuz () {
      if (!this.kl) return 'Esperando el primer KPI del Edge.'
      if (!this.p.vigente) return 'El Edge no está publicando.'
      if (this.kl.situacion === 'sin_dato') return 'Más de 15 s sin lecturas del ESP32-3.'
      if (this.kl.situacion === 'insuficiente') return 'Primera lectura: todavía no hay promedio de 60 s.'
      return { normal: 'Subida menor de ' + this.umbralSubida + ' pts y luz bajo ' + this.umbralNivel + ' %: sin acción.',
               subida: 'Subió ' + this.umbralSubida + ' pts o más de golpe, como una flama. Suma 1 punto.',
               nivel_alto: 'Luz en ' + this.umbralNivel + ' % o más. Suma 1 punto.',
               ambas: 'Subida brusca y nivel alto a la vez. Suma 1 punto.' }[this.kl.motivo]
    },
    hx () { return this.p.influx },
    rangoActual () { return this.rangoLocal || (this.hx && this.hx.rango) || '1h' },
    segRango () { return { '15m': 900, '1h': 3600, '6h': 21600, '24h': 86400 }[(this.hx && this.hx.rango) || '1h'] },
    ventanaTxt () { return { '10s': '10 s', '30s': '30 s', '3m': '3 min', '10m': '10 min' }[this.hx && this.hx.ventana] || '30 s' },
    tFin () { return this.hx ? this.hx.ts : this.p.ahora },
    tIni () { return this.tFin - this.segRango },
    ticks () {
      const paso = { 900: 300, 3600: 900, 21600: 3600, 86400: 14400 }[this.segRango]
      const out = []
      for (let t = Math.ceil(this.tIni / paso) * paso; t <= this.tFin; t += paso) out.push(t)
      return out
    },
    seriesHist () {
      const sr = (this.hx && this.hx.series) || {}
      const defs = [
        { id: 'temperatura', nombre: 'Temperatura', unidad: ' °C', umbral: this.tempAlta, claseUmbral: 'denso', txtUmbral: 'alarma ' + this.tempAlta + ' °C', base: [20, 40] },
        { id: 'luz', nombre: 'Iluminación', unidad: ' %', umbral: this.u.luz_alta_pct, claseUmbral: 'leve', txtUmbral: 'nivel alto ' + this.u.luz_alta_pct + ' %', base: [0, 100], fijo: true },
        { id: 'humedad', nombre: 'Humedad', unidad: ' % HR', umbral: null, claseUmbral: '', txtUmbral: '', base: [0, 100], fijo: true }
      ]
      return defs.map(d => {
        const pts = (sr[d.id] || []).filter(x => x[0] >= this.tIni - 60)
        const vals = pts.map(x => x[1])
        let ymin = d.base[0], ymax = d.base[1]
        if (!d.fijo && vals.length) {
          ymin = Math.min(ymin, Math.floor(Math.min(...vals) / 5) * 5)
          ymax = Math.max(ymax, Math.ceil((Math.max(...vals, d.umbral || 0) + 3) / 5) * 5)
        }
        const s = Object.assign({}, d, { pts, ymin, ymax })
        s.segs = this.cortar(pts, s)
        s.area = s.segs.length === 1 && pts.length > 1 ? this.area(pts, s) : null
        s.ultimo = vals.length ? vals[vals.length - 1].toFixed(1) : '—'
        s.minimo = vals.length ? Math.min(...vals).toFixed(1) : '—'
        s.maximo = vals.length ? Math.max(...vals).toFixed(1) : '—'
        s.valorCursor = this.cursor !== null ? this.valorEn(pts, this.cursor) : null
        return s
      })
    }
  },
  methods: {
    elegirRango (r) { this.rangoLocal = r; this.send({ topic: 'rango', payload: r }) },
    Xh (t) { return (t - this.tIni) / (this.tFin - this.tIni) * 1000 },
    Yh (v, s) { return 8 + (s.ymax - Math.max(s.ymin, Math.min(s.ymax, v))) / (s.ymax - s.ymin) * 116 },
    pctY (v, s) { return (this.Yh(v, s) / 132 * 100).toFixed(1) + '%' },
    cortar (pts, s) {
      const hueco = { 900: 30, 3600: 90, 21600: 540, 86400: 1800 }[this.segRango]
      const segs = []
      let act = []
      pts.forEach((x, i) => {
        if (i > 0 && x[0] - pts[i - 1][0] > hueco) { segs.push(act); act = [] }
        act.push(this.Xh(x[0]).toFixed(1) + ',' + this.Yh(x[1], s).toFixed(1))
      })
      segs.push(act)
      return segs.filter(g => g.length > 1).map(g => g.join(' '))
    },
    area (pts, s) {
      const base = this.Yh(s.ymin, s).toFixed(1)
      return 'M' + this.Xh(pts[0][0]).toFixed(1) + ',' + base + ' L' +
        pts.map(x => this.Xh(x[0]).toFixed(1) + ',' + this.Yh(x[1], s).toFixed(1)).join(' L') +
        ' L' + this.Xh(pts[pts.length - 1][0]).toFixed(1) + ',' + base + ' Z'
    },
    mover (ev) {
      const r = ev.currentTarget.getBoundingClientRect()
      this.cursor = this.tIni + (ev.clientX - r.left) / r.width * (this.tFin - this.tIni)
    },
    valorEn (pts, t) {
      if (!pts.length) return null
      let mejor = pts[0]
      for (const x of pts) if (Math.abs(x[0] - t) < Math.abs(mejor[0] - t)) mejor = x
      return Math.abs(mejor[0] - t) <= this.segRango / 40 ? mejor[1].toFixed(1) : '—'
    },
    pg (v, max, r) { const a = Math.PI * (1 - v / max); return { x: 100 + r * Math.cos(a), y: 100 - r * Math.sin(a) } },
    ag (desde, hasta, max) {
      const a = this.pg(desde, max, 80), b = this.pg(hasta, max, 80)
      return 'M ' + a.x.toFixed(1) + ' ' + a.y.toFixed(1) + ' A 80 80 0 0 1 ' + b.x.toFixed(1) + ' ' + b.y.toFixed(1)
    },
    signo (v) { return typeof v === 'number' ? (v >= 0 ? '+' : '−') + Math.abs(v).toFixed(1) : '—' },
    horaCorta (t) { return new Date(t * 1000).toLocaleTimeString('es-MX', { hour: '2-digit', minute: '2-digit' }) },
    textoEdad (s) {
      if (s === null || s === undefined) return 'sin dato'
      if (s < 2) return 'ahora'
      if (s < 60) return 'hace ' + s + ' s'
      return 'hace ' + Math.floor(s / 60) + ' min ' + (s % 60) + ' s'
    }
  }
}
</script>

<style>
.dt {
  --dt-sup: oklch(1 0 0);
  --dt-tinta: oklch(0.24 0.018 255);
  --dt-tinta-2: oklch(0.43 0.018 255);
  --dt-tinta-3: oklch(0.52 0.014 255);
  --dt-linea: oklch(0.905 0.007 255);
  --dt-rej: oklch(0.945 0.005 255);
  --dt-ok: oklch(0.56 0.13 152);
  --dt-ok-fondo: oklch(0.955 0.035 152);
  --dt-ok-tinta: oklch(0.42 0.1 152);
  --dt-leve: oklch(0.75 0.15 75);
  --dt-leve-fondo: oklch(0.965 0.05 85);
  --dt-leve-tinta: oklch(0.47 0.1 65);
  --dt-denso: oklch(0.56 0.2 27);
  --dt-denso-tinta: oklch(0.48 0.18 27);
  --dt-gris-fondo: oklch(0.95 0.006 255);
  --dt-temp: oklch(0.55 0.17 35);
  --dt-luz: oklch(0.62 0.14 85);
  --dt-hum: oklch(0.52 0.12 245);
  --dt-r: 10px;
  --dt-ease: cubic-bezier(0.25, 1, 0.5, 1);
  display: flex; flex-direction: column; gap: 16px; width: 100%;
  color: var(--dt-tinta);
  font-family: "Segoe UI Variable Text", "Segoe UI", system-ui, -apple-system, Roboto, sans-serif;
  font-size: 14px; line-height: 1.45; font-feature-settings: "tnum" 1;
}
.dt h2, .dt p { margin: 0; }
.dt code { font-family: ui-monospace, "Cascadia Mono", Consolas, monospace; font-size: 12.5px; background: var(--dt-gris-fondo); padding: 1px 5px; border-radius: 4px; }
.dt-nav { display: flex; justify-content: flex-end; margin-bottom: -6px; }
.dt-nav a { color: var(--dt-denso-tinta); font-size: 13px; font-weight: 600; text-decoration: underline; text-underline-offset: 3px; }

.dt-vacio { display: flex; gap: 16px; background: var(--dt-sup); border: 1px solid var(--dt-linea); border-radius: var(--dt-r); padding: 28px; max-width: 720px; }
.dt-vacio h2 { font-size: 18px; font-weight: 650; margin-bottom: 6px; }
.dt-vacio p { color: var(--dt-tinta-2); max-width: 64ch; }
.dt-vacio-punto { flex: none; width: 12px; height: 12px; margin-top: 6px; border-radius: 50%; background: var(--dt-tinta-3); animation: dt-latir 1.6s var(--dt-ease) infinite; }

.dt-banda { display: flex; justify-content: space-between; align-items: center; gap: 24px; flex-wrap: wrap; padding: 20px 26px; border-radius: var(--dt-r); color: oklch(1 0 0); transition: background-color 250ms var(--dt-ease), color 250ms var(--dt-ease); }
.dt-b-normal { background: var(--dt-ok); }
.dt-b-prealarma { background: var(--dt-leve); color: oklch(0.25 0.05 60); }
.dt-b-alarma { background: var(--dt-denso); }
.dt-b-sindatos { background: oklch(0.42 0.02 255); }
.dt-b-novigente { background: var(--dt-sup); color: var(--dt-tinta-2); box-shadow: inset 0 0 0 2px var(--dt-linea); }
.dt-banda-estado { display: flex; align-items: center; gap: 12px; font-size: 34px; font-weight: 700; letter-spacing: -0.02em; line-height: 1.1; }
.dt-banda-detalle { margin-top: 6px; font-size: 15px; opacity: 0.92; }
.dt-banda-der { display: flex; align-items: center; gap: 22px; }
.dt-desglose { list-style: none; margin: 0; padding: 0; display: flex; gap: 6px; }
.dt-desglose li { display: flex; flex-direction: column; min-width: 96px; padding: 7px 12px; border-radius: 8px; background: color-mix(in oklch, currentColor 12%, transparent); }
.dt-desglose li.dt-suma { background: color-mix(in oklch, currentColor 26%, transparent); }
.dt-desglose-nombre { font-size: 12px; opacity: 0.85; }
.dt-desglose-pts { font-size: 17px; font-weight: 650; white-space: nowrap; }
.dt-total { display: flex; align-items: baseline; gap: 4px; }
.dt-total-num { font-size: 52px; font-weight: 750; line-height: 1; letter-spacing: -0.03em; }
.dt-total-uni { font-size: 15px; opacity: 0.85; }
.dt-latido { width: 13px; height: 13px; border-radius: 50%; background: oklch(1 0 0); animation: dt-latir 1.1s var(--dt-ease) infinite; }
@keyframes dt-latir { 0% { box-shadow: 0 0 0 0 oklch(1 0 0 / 0.7); } 70% { box-shadow: 0 0 0 12px oklch(1 0 0 / 0); } 100% { box-shadow: 0 0 0 0 oklch(1 0 0 / 0); } }
.dt-meta { display: flex; flex-wrap: wrap; gap: 6px 20px; margin-top: -6px; padding: 0 4px; font-size: 13px; color: var(--dt-tinta-2); }
.dt-meta-der { margin-left: auto; }
.dt-led { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 6px; vertical-align: 1px; }
.dt-led-on { background: var(--dt-ok); }
.dt-led-off { background: var(--dt-denso); }

.dt-panel { min-width: 0; background: var(--dt-sup); border: 1px solid var(--dt-linea); border-radius: var(--dt-r); padding: 18px 20px; }
.dt-cab { display: flex; justify-content: space-between; align-items: flex-start; gap: 12px; }
.dt-cab h2, .dt-hist-cab h2 { font-size: 16px; font-weight: 650; }
.dt-pie { margin-top: 10px; font-size: 12px; color: var(--dt-tinta-3); }
.dt-nota { font-size: 13px; color: var(--dt-tinta-2); }
.dt-apagado .dt-g-valor { opacity: 0.4; }

.dt-kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(440px, 1fr)); gap: 16px; }
.dt-kpi-cuerpo { display: grid; grid-template-columns: 220px 1fr; gap: 22px; align-items: center; margin-top: 8px; }
.dt-gauge { width: 100%; display: block; }
.dt-g-fondo { fill: none; stroke: var(--dt-rej); stroke-width: 16; }
.dt-g-banda { fill: none; stroke-width: 4; }
.dt-gb-ok { stroke: var(--dt-ok); }
.dt-gb-leve { stroke: var(--dt-leve); }
.dt-gb-denso { stroke: var(--dt-denso); }
.dt-g-valor { fill: none; stroke-width: 16; transition: stroke 250ms var(--dt-ease); }
.dt-gv-normal { stroke: var(--dt-ok); }
.dt-gv-leve { stroke: var(--dt-leve); }
.dt-gv-denso { stroke: var(--dt-denso); }
.dt-g-num { font-size: 34px; font-weight: 700; fill: var(--dt-tinta); letter-spacing: -0.02em; }
.dt-g-chico { font-size: 22px; fill: var(--dt-tinta-3); font-weight: 600; }
.dt-g-uni { font-size: 12.5px; fill: var(--dt-tinta-2); }
.dt-g-esc { font-size: 11px; fill: var(--dt-tinta-3); }
.dt-lado { display: flex; flex-direction: column; gap: 10px; }
.dt-cifra { font-size: 44px; font-weight: 700; letter-spacing: -0.03em; line-height: 1; }
.dt-cifra span { font-size: 16px; font-weight: 500; color: var(--dt-tinta-2); letter-spacing: 0; }
.dt-apagado .dt-cifra { font-size: 30px; color: var(--dt-tinta-3); }
.dt-cifra-alerta { color: var(--dt-denso-tinta); }
.dt-tendencia { display: flex; align-items: center; gap: 6px; font-size: 14px; font-weight: 550; color: var(--dt-tinta-2); }
.dt-tendencia svg { width: 16px; height: 16px; fill: none; stroke: currentColor; stroke-width: 2; stroke-linecap: round; stroke-linejoin: round; }
.dt-t-aumento { color: var(--dt-denso-tinta); }
.dt-datos { margin: 0; display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 12px; }
.dt-datos > div { display: flex; flex-direction: column; }
.dt-datos dt { font-family: ui-monospace, "Cascadia Mono", Consolas, monospace; font-size: 12px; font-weight: 700; color: var(--dt-tinta-2); }
.dt-datos dd { margin: 0; font-size: 20px; font-weight: 650; }
.dt-datos small { font-size: 12px; color: var(--dt-tinta-2); }

.dt-etq { flex: none; display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px; border-radius: 999px; font-size: 12.5px; font-weight: 650; white-space: nowrap; }
.dt-etq::before { content: ""; width: 7px; height: 7px; border-radius: 50%; background: currentColor; }
.dt-etq-normal { background: var(--dt-ok-fondo); color: var(--dt-ok-tinta); }
.dt-etq-leve { background: var(--dt-leve-fondo); color: var(--dt-leve-tinta); }
.dt-etq-na { background: var(--dt-gris-fondo); color: var(--dt-tinta-2); }

/* Historial · InfluxDB */
.dt-hist-cab { display: flex; justify-content: space-between; align-items: flex-start; gap: 16px; flex-wrap: wrap; margin-bottom: 12px; }
.dt-hist-cab .dt-nota { margin-top: 3px; }
.dt-rangos { display: inline-flex; border: 1px solid var(--dt-linea); border-radius: 8px; overflow: hidden; }
.dt-rangos button { font: inherit; font-size: 13px; font-weight: 600; padding: 6px 14px; border: 0; background: var(--dt-sup); color: var(--dt-tinta-2); cursor: pointer; transition: background-color 150ms var(--dt-ease), color 150ms var(--dt-ease); }
.dt-rangos button + button { border-left: 1px solid var(--dt-linea); }
.dt-rangos button:hover { background: var(--dt-gris-fondo); color: var(--dt-tinta); }
.dt-rangos button:focus-visible { outline: 2px solid var(--dt-hum); outline-offset: -2px; }
.dt-rangos button.dt-activo { background: var(--dt-tinta); color: oklch(1 0 0); }
.dt-error { color: var(--dt-denso-tinta); font-size: 13.5px; padding: 10px 0; }
.dt-cargando { padding: 24px 0; }
.dt-series { display: flex; flex-direction: column; }
.dt-serie { display: grid; grid-template-columns: 170px 1fr 92px; gap: 14px; align-items: center; padding: 10px 0; border-bottom: 1px solid var(--dt-rej); }
.dt-serie-nombre { font-size: 13px; font-weight: 650; color: var(--dt-tinta-2); }
.dt-serie-valor { font-size: 26px; font-weight: 700; letter-spacing: -0.02em; line-height: 1.15; }
.dt-serie-valor span { font-size: 13px; font-weight: 500; color: var(--dt-tinta-2); margin-left: 3px; letter-spacing: 0; }
.dt-serie-rango { font-size: 12px; color: var(--dt-tinta-3); }
.dt-serie-svg { width: 100%; height: 96px; display: block; cursor: crosshair; }
.dt-serie-esc { position: relative; height: 96px; font-size: 11.5px; color: var(--dt-tinta-3); }
.dt-serie-esc span { position: absolute; left: 0; transform: translateY(-50%); white-space: nowrap; }
.dt-u-txt { font-weight: 600; }
.dt-ut-denso { color: var(--dt-denso-tinta); }
.dt-ut-leve { color: var(--dt-leve-tinta); }
.dt-rejilla { stroke: var(--dt-rej); stroke-width: 1; }
.dt-umbral { stroke-width: 1.25; stroke-dasharray: 5 4; }
.dt-u-leve { stroke: var(--dt-leve); }
.dt-u-denso { stroke: var(--dt-denso); }
.dt-linea { fill: none; stroke-width: 2; stroke-linejoin: round; stroke-linecap: round; }
.dt-l-temperatura { stroke: var(--dt-temp); }
.dt-l-luz { stroke: var(--dt-luz); }
.dt-l-humedad { stroke: var(--dt-hum); }
.dt-area { opacity: 0.1; }
.dt-area-temperatura { fill: var(--dt-temp); }
.dt-area-luz { fill: var(--dt-luz); }
.dt-area-humedad { fill: var(--dt-hum); }
.dt-cursor { stroke: var(--dt-tinta-2); stroke-width: 1; stroke-dasharray: 3 3; }
.dt-eje-t { position: relative; height: 22px; margin: 4px 106px 0 184px; font-size: 11.5px; color: var(--dt-tinta-3); }
.dt-eje-t span { position: absolute; top: 4px; transform: translateX(-50%); white-space: nowrap; }

@media (max-width: 760px) {
  .dt-kpis { grid-template-columns: 1fr; }
  .dt-kpi-cuerpo { grid-template-columns: 1fr; }
  .dt-gauge { max-width: 240px; margin: 0 auto; }
  .dt-banda-estado { font-size: 28px; }
  .dt-banda-der { width: 100%; }
  .dt-serie { grid-template-columns: 1fr; }
  .dt-serie-esc { display: none; }
  .dt-eje-t { margin: 4px 0 0; }
  .dt-meta-der { margin-left: 0; }
}
@media (prefers-reduced-motion: reduce) {
  .dt-latido, .dt-vacio-punto { animation: none; }
  .dt-banda, .dt-g-valor, .dt-rangos button { transition: none; }
}
</style>
