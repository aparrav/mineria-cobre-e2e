"""
mina_cargar_bronce - Sube los CSV del simulador a Snowflake (capa BRONZE).

Patrón estándar de carga en Snowflake:
  1) LIST      : consulta qué archivos ya están en el STAGE (la "carpeta" en Snowflake).
  2) PUT       : sube solo los CSV locales que todavía no están en el stage.
  3) COPY INTO : inserta en la tabla las filas de los archivos aún no cargados.

POR QUÉ LIST + OVERWRITE=TRUE (y no el PUT por defecto):
  Con OVERWRITE=FALSE el conector verifica en S3 si cada archivo existe antes de subirlo,
  y esa verificación es rechazada (403) con las credenciales temporales del stage.
  Por eso decidimos nosotros qué subir: comparamos la carpeta local con LIST.

IDEMPOTENCIA (dos niveles):
  - PUT : solo sube archivos que no estén en el stage.
  - COPY: Snowflake recuerda qué archivos ya cargó en cada tabla (64 días) y los salta.
  Re-ejecutar la tarea no duplica filas.

Limitación consciente: si un CSV ya subido se regenerara con OTRO contenido, no se
volvería a subir. Nuestro simulador es determinístico, así que eso no ocurre.
"""

from pathlib import Path

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sdk import Asset, dag, task

CARPETA_BRONCE = Path("/usr/local/airflow/include/bronce")   # donde escribe el simulador
STAGE = "@MINERIA.BRONZE.STG_MINA"
TABLAS = ["ciclos_flota", "estados_equipo", "planta_turno", "plan_mensual"]


@dag(
    dag_id="mina_cargar_bronce",
    schedule=[Asset("mina_bronce_archivos")],   # corre cuando el simulador genera archivos
    catchup=False,
    max_active_runs=1,                          # nunca dos cargas a la vez sobre el mismo stage
    default_args={"owner": "arnoldo", "retries": 0},   # 0 mientras probamos; luego volvemos a 2
    tags=["mineria", "bronce", "snowflake"],
    doc_md=__doc__,
)
def mina_cargar_bronce():

    @task(outlets=[Asset("mina_bronce_snowflake")])   # avisa a la capa SILVER (más adelante)
    def cargar_tablas() -> dict:
        hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
        conn = hook.get_conn()          # UNA sola sesión para toda la tarea (un login)
        cur = conn.cursor()
        resumen = {}

        try:
            for tabla in TABLAS:
                carpeta = CARPETA_BRONCE / tabla
                destino = f"{STAGE}/{tabla}/"

                # 1) LIST: nombres de archivos que ya están en el stage para esta tabla.
                #    Devuelve rutas tipo 'stg_mina/ciclos_flota/ciclos_flota_20260618.csv.gz';
                #    Path(...).name se queda solo con el nombre del archivo.
                cur.execute(f"LIST {destino}")
                en_stage = {Path(fila[0]).name for fila in cur.fetchall()}

                # Archivos locales que faltan arriba (en el stage quedan con extensión .gz)
                locales = sorted(carpeta.glob("*.csv"))
                nuevos = [p for p in locales if f"{p.name}.gz" not in en_stage]

                # 2) PUT: subir solo lo nuevo.
                if not en_stage and nuevos:
                    # Stage vacío (primera carga): un solo PUT con comodín, mucho más rápido.
                    cur.execute(f"PUT 'file://{carpeta}/*.csv' {destino} "
                                f"AUTO_COMPRESS=TRUE OVERWRITE=TRUE")
                else:
                    # Cargas diarias: normalmente 1 archivo nuevo por tabla.
                    for archivo in nuevos:
                        cur.execute(f"PUT 'file://{archivo}' {destino} "
                                    f"AUTO_COMPRESS=TRUE OVERWRITE=TRUE")

                # 3) COPY INTO: carga a la tabla los archivos del stage aún no cargados.
                #    MATCH_BY_COLUMN_NAME: une columnas por NOMBRE (no por posición).
                #    INCLUDE_METADATA: llena las columnas de trazabilidad.
                cur.execute(f"""
                    COPY INTO MINERIA.BRONZE.{tabla.upper()}
                    FROM {destino}
                    FILE_FORMAT = (FORMAT_NAME = 'MINERIA.BRONZE.FF_CSV_MINA')
                    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                    INCLUDE_METADATA = (ARCHIVO_ORIGEN = METADATA$FILENAME,
                                        CARGADO_EN = METADATA$START_SCAN_TIME)
                """)
                # Una fila por archivo: (archivo, estado, filas_leidas, filas_cargadas, ...).
                # Sin nada nuevo devuelve una sola fila con "0 files processed".
                resultado = cur.fetchall()
                cargados = [r for r in resultado if len(r) > 3 and r[1] == "LOADED"]
                filas = sum(int(r[3]) for r in cargados)

                resumen[tabla] = {"subidos": len(nuevos),
                                  "archivos_cargados": len(cargados),
                                  "filas_cargadas": filas}
                print(f"{tabla}: {len(nuevos)} archivos subidos, "
                      f"{len(cargados)} cargados, {filas} filas")
        finally:
            # Pase lo que pase (éxito o error), cerramos la sesión con Snowflake.
            cur.close()
            conn.close()

        return resumen

    cargar_tablas()


mina_cargar_bronce()
