-- fct_produccion_diaria: un registro por día y concentradora (serie para gráficos de tendencia).
-- Ley y recuperación se calculan PONDERADAS (por tonelaje y por cobre alimentado),
-- nunca como promedio simple de los turnos.
select
    fecha,
    concentradora_id,
    sum(horas_operacion)                                         as horas_operacion,
    sum(toneladas_tratadas)                                      as toneladas_tratadas,
    -- ley ponderada = cobre contenido / toneladas
    round(sum(toneladas_tratadas * ley_alimentacion_pct)
          / nullif(sum(toneladas_tratadas), 0), 4)               as ley_pct,
    -- recuperación ponderada = cobre fino / cobre contenido en la alimentación
    round(sum(cobre_fino_t)
          / nullif(sum(toneladas_tratadas * ley_alimentacion_pct / 100), 0) * 100, 3)
                                                                 as recuperacion_pct,
    round(sum(cobre_fino_t), 2)                                  as cobre_fino_t
from {{ ref('stg_planta_turno') }}      -- ref(): dbt sabe que este modelo depende de silver
group by fecha, concentradora_id
