"""
mina_generar_dia - Capa BRONCE del proyecto minero.

Cada corrida simula UN dia completo de operacion (el dia anterior a la corrida),
igual que un proceso nocturno real que consolida lo ocurrido ayer.

catchup=True: al activar el DAG, Airflow crea una corrida por cada dia desde
start_date hasta hoy (~180 corridas). Asi se "rellena" la historia (backfill)
y el panel tiene tendencias desde el primer dia.
"""

from datetime import timedelta
from zoneinfo import ZoneInfo

import pendulum
from airflow.sdk import Asset, dag, task

from include.simulador.generador import generar_dia   # la logica vive fuera del DAG

ZONA_CHILE = ZoneInfo("America/Santiago")


@dag(
    dag_id="mina_generar_dia",
    schedule="0 1 * * *",            # todos los dias a la 01:00 (hora de Chile)
    start_date=pendulum.datetime(2026, 6, 19, 1, tz="America/Santiago"),
    catchup=True,                    # genera tambien los dias pasados desde start_date
    max_active_runs=4,               # maximo 4 dias en paralelo, para no saturar el PC
    default_args={"owner": "arnoldo", "retries": 1},
    tags=["mineria", "bronce", "simulador"],
    doc_md=__doc__,                  # muestra el texto de arriba en la UI de Airflow
)
def mina_generar_dia():

    # outlets: al terminar, avisa que hay archivos nuevos (para encadenar la carga a Snowflake)
    @task(outlets=[Asset("mina_bronce_archivos")])
    def generar_datos_del_dia(logical_date=None) -> dict:
        # logical_date = fecha-hora "logica" de la corrida (la 01:00 del dia D).
        # Simulamos el dia ANTERIOR (D-1) completo. Si se lanza a mano sin fecha, usa ahora.
        momento = logical_date or pendulum.now("America/Santiago")
        fecha = momento.astimezone(ZONA_CHILE).date() - timedelta(days=1)

        resumen = generar_dia(fecha)
        print(f"Dia simulado {fecha}: {resumen}")       # queda en el log de la tarea
        return {"fecha": fecha.isoformat(), **resumen}   # queda en XCom

    generar_datos_del_dia()


mina_generar_dia()
