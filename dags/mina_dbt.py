"""
mina_dbt - Transformaciones dbt del proyecto minero (SILVER y, más adelante, GOLD).

Cosmos lee el proyecto dbt y crea UNA tarea de Airflow por cada modelo, seguida de
las pruebas de ese modelo. Así, en la UI se ve qué modelo falló y se puede reintentar
solo ese, en vez de relanzar todo el `dbt build`.

Se dispara cuando mina_cargar_bronce termina (Asset "mina_bronce_snowflake").
"""

from pathlib import Path

import pendulum
from airflow.sdk import Asset
from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig

RUTA_DBT = Path("/usr/local/airflow/include/dbt/mineria")   # carpeta del proyecto dbt

# Conexión: usamos el MISMO profiles.yml que probamos a mano (usuario y clave desde el .env)
perfil = ProfileConfig(
    profile_name="mineria",
    target_name="dev",
    profiles_yml_filepath=RUTA_DBT / "profiles.yml",
)

# dbt vive en su propio entorno virtual (instalado en el Dockerfile)
ejecucion = ExecutionConfig(
    dbt_executable_path="/usr/local/airflow/dbt_venv/bin/dbt",
)

mina_dbt = DbtDag(
    dag_id="mina_dbt",
    project_config=ProjectConfig(RUTA_DBT),
    profile_config=perfil,
    execution_config=ejecucion,
    operator_args={"install_deps": False},        # no usamos paquetes externos (y no hay git)
    schedule=[Asset("mina_bronce_snowflake")],    # corre cuando bronce termina de cargar
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Santiago"),
    catchup=False,
    max_active_runs=1,                            # nunca dos transformaciones a la vez
    default_args={"owner": "arnoldo", "retries": 1},
    tags=["mineria", "dbt", "silver"],
    doc_md=__doc__,
)
