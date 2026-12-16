"""
generador.py - Simulador de un dia de operacion de una mina de cobre a rajo abierto.

QUE HACE
  Genera, para UNA fecha, los datos que en una mina real vendrian de tres sistemas:
    1) Sistema de gestion de flota (FMS): ciclos de camiones y estados de cada equipo.
    2) Historiador de planta: tratamiento, ley y recuperacion por turno y concentradora.
    3) Planificacion: el plan mensual (presupuesto) contra el que se compara lo real.
  Escribe cada tabla como CSV en include/bronce/<tabla>/  (capa bronce = datos crudos).

POR QUE ES DETERMINISTICO
  Cada numero aleatorio sale de un generador "sembrado" con la fecha (y el equipo).
  Si se vuelve a generar el mismo dia, se obtienen EXACTAMENTE los mismos datos.
  Eso hace el proceso IDEMPOTENTE: re-ejecutar una corrida de Airflow no duplica
  ni cambia nada, solo sobrescribe el archivo con el mismo contenido.

SIMPLIFICACIONES (es un ejercicio, no una mina real)
  - La flota simulada (12 camiones, 3 palas) representa solo una parte de la mina,
    por eso su tonelaje no tiene que cuadrar con lo que tratan las concentradoras.
  - Capacidades aproximadas; OGP1 usa la cifra publica de 152.000 toneladas/dia.
"""

import csv
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path

# ---------------------------------------------------------------------------
# DATOS MAESTROS (en la etapa de dbt pasaran a ser "seeds": CSV versionados)
# ---------------------------------------------------------------------------
CARPETA_BRONCE = Path("/usr/local/airflow/include/bronce")   # ruta dentro del contenedor

CAMIONES = [f"CAEX-{n:02d}" for n in range(1, 13)]   # CAEX-01 ... CAEX-12
CAPACIDAD_CAMION_T = 300                              # toneladas nominales por viaje
PALAS = ["PALA-01", "PALA-02", "PALA-03"]             # cada pala trabaja en una "fase" del rajo

CONCENTRADORAS = {
    "LC":   {"nombre": "Los Colorados", "capacidad_tpd": 130_000},
    "LS":   {"nombre": "Laguna Seca",   "capacidad_tpd": 140_000},
    "OGP1": {"nombre": "OGP1",          "capacidad_tpd": 152_000},
}

FECHA_BASE = date(2026, 6, 18)   # primer dia simulado; referencia para la tendencia de ley
MINUTOS_DIA = 24 * 60            # 1.440 minutos


# ---------------------------------------------------------------------------
# FUNCIONES DE APOYO
# ---------------------------------------------------------------------------
def _rng(*partes) -> random.Random:
    """Crea un generador aleatorio sembrado con un texto (ej: '2026-12-15|CAEX-03|ciclos').
    Misma semilla -> misma secuencia de numeros -> datos reproducibles."""
    return random.Random("|".join(str(p) for p in partes))


def ley_tendencia(fecha: date) -> float:
    """Ley media de cobre (%) esperada para una fecha.
    Baja 0,02 puntos cada 30 dias: en mineria la ley suele declinar a medida que
    el rajo se profundiza. Es justamente lo que presiona la produccion en la realidad."""
    dias = (fecha - FECHA_BASE).days
    return 0.72 - 0.02 * dias / 30


def turno_de(minuto: int) -> str:
    """Turno A = 08:00 a 20:00, turno B = 20:00 a 08:00 (sistema 2x12 horas)."""
    return "A" if 8 * 60 <= minuto < 20 * 60 else "B"


def _a_timestamp(fecha: date, minuto: int) -> str:
    """Convierte 'minuto del dia' (0-1440) en fecha-hora texto: '2026-12-15 08:30:00'."""
    return (datetime.combine(fecha, time()) + timedelta(minutes=minuto)).isoformat(sep=" ")


# ---------------------------------------------------------------------------
# FLOTA: ESTADOS DE CADA CAMION
# ---------------------------------------------------------------------------
def simular_estados(fecha: date, camion: str) -> list:
    """Devuelve 1.440 estados: lo que hizo el camion en cada minuto del dia.
    Estados posibles: operativo, demora, mantencion_programada, falla."""
    rng = _rng(fecha, camion, "estados")
    estados = ["operativo"] * MINUTOS_DIA

    # Cambio de turno: 30 minutos de demora a las 08:00 y a las 20:00
    for inicio in (8 * 60, 20 * 60):
        for m in range(inicio, inicio + 30):
            estados[m] = "demora"

    # Mantencion programada: cada camion cada 15 dias, repartidos en dias distintos
    if (fecha.toordinal() + CAMIONES.index(camion)) % 15 == 0:
        for m in range(8 * 60, 16 * 60):          # 8 horas, de 08:00 a 16:00
            estados[m] = "mantencion_programada"

    # Falla imprevista: 10% de probabilidad por dia; duracion media 4 h, tope 12 h
    if rng.random() < 0.10:
        inicio = rng.randrange(MINUTOS_DIA)
        duracion = int(min(rng.expovariate(1 / 240), 720))
        for m in range(inicio, min(inicio + duracion, MINUTOS_DIA)):
            estados[m] = "falla"

    return estados


def filas_estados(fecha: date, camion: str, estados: list) -> list:
    """Comprime la lista minuto a minuto en tramos continuos, como los registra un FMS:
    [operativo x 480, demora x 30, ...] -> filas (inicio, fin, estado, minutos)."""
    filas = []
    inicio = 0
    for m in range(1, MINUTOS_DIA + 1):
        # Se cierra un tramo cuando termina el dia o cuando cambia el estado
        if m == MINUTOS_DIA or estados[m] != estados[inicio]:
            filas.append({
                "fecha": fecha.isoformat(),
                "equipo_id": camion,
                "inicio": _a_timestamp(fecha, inicio),
                "fin": _a_timestamp(fecha, m),
                "estado": estados[inicio],
                "minutos": m - inicio,
            })
            inicio = m
    return filas


# ---------------------------------------------------------------------------
# FLOTA: CICLOS (VIAJES) DE CADA CAMION
# ---------------------------------------------------------------------------
def simular_ciclos(fecha: date, camion: str, estados: list) -> list:
    """Simula los viajes del camion: cargar en la pala -> transportar -> descargar -> volver.
    Un viaje solo ocurre si el camion estuvo 'operativo' durante todo ese tiempo."""
    rng = _rng(fecha, camion, "ciclos")
    ley_dia = ley_tendencia(fecha)
    ciclos = []
    t = 0
    while t < MINUTOS_DIA:
        duracion = max(25, int(rng.gauss(38, 5)))   # ciclo tipico ~38 minutos
        fin = t + duracion
        if fin <= MINUTOS_DIA and all(e == "operativo" for e in estados[t:fin]):
            pala = rng.choice(PALAS)
            es_mineral = rng.random() < 0.45        # 45% mineral, 55% esteril (lastre)
            ciclos.append({
                "ciclo_id": f"{fecha:%Y%m%d}-{camion}-{len(ciclos) + 1:03d}",
                "fecha": fecha.isoformat(),
                "turno": turno_de(t),
                "equipo_id": camion,
                "pala_id": pala,
                "inicio": _a_timestamp(fecha, t),
                "fin": _a_timestamp(fecha, fin),
                "origen": f"FASE-{pala[-1]}",
                "destino": "CHANCADOR" if es_mineral else "BOTADERO",
                "material": "mineral" if es_mineral else "esteril",
                "toneladas": round(rng.gauss(CAPACIDAD_CAMION_T * 0.97, 9), 1),
                # La ley solo aplica al mineral; el esteril queda vacio (sera NULL en Snowflake)
                "ley_cu_pct": round(max(0.2, rng.gauss(ley_dia, 0.08)), 3) if es_mineral else "",
            })
            t = fin                                 # el siguiente viaje parte donde termino este
        else:
            t += 1                                  # no estaba operativo: avanzamos un minuto
    return ciclos


# ---------------------------------------------------------------------------
# PLANTA: TRATAMIENTO POR TURNO EN CADA CONCENTRADORA
# ---------------------------------------------------------------------------
def simular_planta(fecha: date) -> list:
    """Una fila por concentradora y turno, como un resumen del historiador de planta."""
    filas = []
    for conc_id, conc in CONCENTRADORAS.items():
        for turno in ("A", "B"):
            rng = _rng(fecha, conc_id, turno, "planta")
            horas = 12.0
            if rng.random() < 0.08:                 # 8% de los turnos tiene una detencion
                horas -= rng.uniform(1, 6)
            tph = conc["capacidad_tpd"] / 24 * rng.uniform(0.93, 1.02)   # toneladas por hora
            ley = max(0.3, rng.gauss(ley_tendencia(fecha), 0.03))
            recuperacion = min(91.0, max(80.0, rng.gauss(86.0, 1.5)))   # % de cobre recuperado
            filas.append({
                "fecha": fecha.isoformat(),
                "turno": turno,
                "concentradora_id": conc_id,
                "horas_operacion": round(horas, 2),
                "toneladas_tratadas": round(tph * horas),
                "ley_alimentacion_pct": round(ley, 3),
                "recuperacion_pct": round(recuperacion, 2),
            })
    return filas


# ---------------------------------------------------------------------------
# PLAN MENSUAL (PRESUPUESTO)
# ---------------------------------------------------------------------------
def plan_del_mes(fecha: date) -> list:
    """Plan del mes al que pertenece la fecha. Es algo optimista en ley (+0,01),
    para que el analisis de diferencias 'real vs plan' tenga algo que explicar."""
    primer_dia = fecha.replace(day=1)
    siguiente_mes = (primer_dia + timedelta(days=32)).replace(day=1)
    dias = (siguiente_mes - primer_dia).days
    mitad_mes = primer_dia + timedelta(days=dias // 2)
    return [
        {
            "mes": primer_dia.isoformat(),
            "concentradora_id": conc_id,
            "toneladas_plan": round(conc["capacidad_tpd"] * dias * 0.95),   # 95% de capacidad
            "ley_plan_pct": round(ley_tendencia(mitad_mes) + 0.01, 3),
            "recuperacion_plan_pct": 86.5,
        }
        for conc_id, conc in CONCENTRADORAS.items()
    ]


# ---------------------------------------------------------------------------
# ESCRITURA DE ARCHIVOS Y FUNCION PRINCIPAL
# ---------------------------------------------------------------------------
def escribir_csv(tabla: str, sufijo: str, filas: list) -> Path:
    """Escribe include/bronce/<tabla>/<tabla>_<sufijo>.csv (sobrescribe si ya existe)."""
    carpeta = CARPETA_BRONCE / tabla
    carpeta.mkdir(parents=True, exist_ok=True)
    ruta = carpeta / f"{tabla}_{sufijo}.csv"
    with ruta.open("w", newline="", encoding="utf-8") as archivo:
        escritor = csv.DictWriter(archivo, fieldnames=list(filas[0].keys()))
        escritor.writeheader()
        escritor.writerows(filas)
    return ruta


def generar_dia(fecha: date) -> dict:
    """Genera y guarda todas las tablas de un dia. Devuelve cuantas filas tiene cada una."""
    ciclos, estados_todos = [], []
    for camion in CAMIONES:
        estados = simular_estados(fecha, camion)
        ciclos += simular_ciclos(fecha, camion, estados)
        estados_todos += filas_estados(fecha, camion, estados)

    dia = f"{fecha:%Y%m%d}"
    tablas = [
        ("ciclos_flota",   dia,                 ciclos),
        ("estados_equipo", dia,                 estados_todos),
        ("planta_turno",   dia,                 simular_planta(fecha)),
        ("plan_mensual",   f"{fecha:%Y%m}",     plan_del_mes(fecha)),   # un archivo por mes
    ]
    resumen = {}
    for tabla, sufijo, filas in tablas:
        escribir_csv(tabla, sufijo, filas)
        resumen[tabla] = len(filas)
    return resumen
