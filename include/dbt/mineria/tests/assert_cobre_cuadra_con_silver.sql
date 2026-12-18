-- Conciliación: el cobre fino total de gold debe ser igual al de silver.
-- Si una agregación pierde o duplica filas, esta prueba lo detecta.
with gold as (
    select sum(cobre_fino_t) as total from {{ ref('fct_produccion_diaria') }}
),
silver as (
    select sum(cobre_fino_t) as total from {{ ref('stg_planta_turno') }}
)
select gold.total as gold_total, silver.total as silver_total
from gold, silver
where abs(gold.total - silver.total) > 1     -- tolerancia de 1 t por redondeos
