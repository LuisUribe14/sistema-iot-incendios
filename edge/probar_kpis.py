"""
Comprueba que el Edge calcula los dos KPI con la fórmula y los criterios de la asignación 13.

Usa las mismas funciones que el Edge (no una copia) con los ejemplos de la asignación
y algunos casos límite. No necesita broker.

Uso:
    python edge\\probar_kpis.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import edge_incendios as edge  # noqa: E402

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

resultados = []


def caso(descripcion, obtenido, esperado, tolerancia=0.01):
    if esperado is None or obtenido is None:
        bien = obtenido is esperado
    elif isinstance(esperado, tuple):
        bien = obtenido == esperado
    else:
        bien = abs(obtenido - esperado) <= tolerancia
    resultados.append(bien)
    print(f"  {'OK   ' if bien else 'FALLA'}  {descripcion}: obtenido {obtenido!r}, esperado {esperado!r}")


print("KPI 1 · Elevación de humo sobre la línea base   E = (H − L) / L × 100")
caso("ejemplo de la A13: L = 800, H = 1240", edge.elevacion_humo(1240, 800), 55.0)
caso("sin cambio: H = L", edge.elevacion_humo(800, 800), 0.0)
caso("aire más limpio que la base: H < L (se publica negativo y el panel muestra 0)",
     edge.elevacion_humo(720, 800), -10.0)
caso("sin línea base todavía", edge.elevacion_humo(1240, None), None)
caso("rango con E = 29.9 %", edge.rango_humo(29.9), ("normal", 0))
caso("rango con E = 30 %", edge.rango_humo(30.0), ("leve", 1))
caso("rango con E = 99.9 %", edge.rango_humo(99.9), ("leve", 1))
caso("rango con E = 100 %", edge.rango_humo(100.0), ("denso", 2))

# H es el promedio de las últimas 12 lecturas: se alimenta la señal como lo hace el Edge.
s = edge.Senal("humo")
s.linea_base = 800.0
for v in [800] * 6 + [1680] * 6:          # 6 lecturas limpias y 6 con humo
    s.metrica = v
    edge.evaluar_senal(s, None, False)
caso("H con 6 lecturas de 800 y 6 de 1680 (promedio 1240)", s.h_promedio, 1240.0)
caso("E calculado por el Edge con esas 12 lecturas", s.aumento, 55.0)
for v in [1680] * 12:
    s.metrica = v
    edge.evaluar_senal(s, None, False)
caso("H usa solo las últimas 12 (todas 1680)", s.h_promedio, 1680.0)
caso("E con H = 1680 y L = 800", s.aumento, 110.0)

print("\nKPI 2 · Velocidad de aumento de temperatura   K = 60 × Σ[(ti − t̄)(Ti − T̄)] / Σ[(ti − t̄)²]")
caso("ejemplo de la A13: 27 °C a 0 s, 28 °C a 30 s, 29 °C a 60 s",
     edge.pendiente_por_minuto([(0, 27), (30, 28), (60, 29)]), 2.0)
caso("temperatura estable", edge.pendiente_por_minuto([(0, 25), (5, 25), (10, 25), (15, 25)]), 0.0)
caso("enfriamiento de 1 °C cada 10 s", edge.pendiente_por_minuto([(0, 40), (10, 39), (20, 38)]), -6.0)
caso("calentamiento rápido de 1 °C cada 5 s",
     edge.pendiente_por_minuto([(t, 25 + t / 5) for t in range(0, 60, 5)]), 12.0)
caso("solo 2 muestras: no se calcula", edge.pendiente_por_minuto([(0, 25), (30, 30)]), None)
caso("3 muestras en menos de 10 s: no se calcula",
     edge.pendiente_por_minuto([(0, 25), (4, 26), (8, 27)]), None)
caso("mismas marcas de tiempo (denominador 0): no se calcula",
     edge.pendiente_por_minuto([(5, 25), (5, 26), (5, 27), (5, 28)]), None)

print("\nKPI 3 · Subida de iluminación sobre los últimos 60 s   S = I − Ī")
caso("luz estable: I = 68 %, Ī = 67.5 %", edge.subida_luz(68.0, 67.5), 0.5)
caso("flama: I = 100 %, Ī = 68 %", edge.subida_luz(100.0, 68.0), 32.0)
caso("primera lectura, sin promedio previo: no se calcula", edge.subida_luz(68.0, None), None)
caso("S = 24.9 e I = 80 %: normal", edge.motivo_luz(80.0, 24.9), ("normal", 0))
caso("S = 25 e I = 80 %: subida brusca", edge.motivo_luz(80.0, 25.0), ("subida", 1))
caso("S = 2 e I = 95 %: nivel alto", edge.motivo_luz(95.0, 2.0), ("nivel_alto", 1))
caso("S = 32 e I = 100 %: las dos causas suman 1 punto", edge.motivo_luz(100.0, 32.0), ("ambas", 1))

total, bien = len(resultados), sum(resultados)
print(f"\n{bien}/{total} casos correctos")
sys.exit(0 if bien == total else 1)
