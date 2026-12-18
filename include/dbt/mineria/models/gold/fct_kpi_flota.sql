-- fct_kpi_flota: KPIs de cada camión por mes.
--   Disponibilidad física = horas sin mantención ni falla / horas totales   (¿el equipo está sano?)
--   Utilización           = horas operando / horas disponibles             (¿lo usamos cuando está sano?)
--   MTBF = horas operando / n° de fallas   (tiempo medio entre fallas: más alto es mejor)
--   MTTR = horas en falla / n° de fallas   (tiempo medio de reparación: más bajo es mejor)

with estados as (
    select
        date_trunc('month', fecha)::date                         as mes,
        equipo_id,
        sum(minutos)                                             as min_totales,
        sum(iff(estado = 'operativo', minutos, 0))               as min_operativo,
        sum(iff(estado = 'demora', minutos, 0))                  as min_demora,
        sum(iff(estado = 'mantencion_programada', minutos, 0))   as min_mant_programada,
        sum(iff(estado = 'falla', minutos, 0))                   as min_falla,
        count_if(estado = 'falla')                               as n_fallas   -- cada tramo de falla = 1 evento
    from {{ ref('stg_estados_equipo') }}
    group by 1, 2
),

disponibles as (
    select
        *,
        min_totales - min_mant_programada - min_falla            as min_disponibles
    from estados
),

ciclos as (
    select
        date_trunc('month', fecha)::date                         as mes,
        equipo_id,
        count(*)                                                 as n_ciclos,
        sum(toneladas)                                           as toneladas_movidas,
        sum(iff(material = 'mineral', toneladas, 0))             as toneladas_mineral,
        round(avg(duracion_min), 1)                              as ciclo_promedio_min
    from {{ ref('stg_ciclos_flota') }}
    group by 1, 2
)

select
    d.mes,
    d.equipo_id,
    round(d.min_totales / 60, 1)                                         as horas_totales,
    round(d.min_disponibles / 60, 1)                                     as horas_disponibles,
    round(d.min_operativo / 60, 1)                                       as horas_operativas,
    round(d.min_disponibles / d.min_totales * 100, 2)                    as disponibilidad_pct,
    round(d.min_operativo / nullif(d.min_disponibles, 0) * 100, 2)       as utilizacion_pct,
    d.n_fallas,
    round(d.min_operativo / 60 / nullif(d.n_fallas, 0), 1)               as mtbf_h,   -- NULL si no falló
    round(d.min_falla / 60 / nullif(d.n_fallas, 0), 1)                   as mttr_h,
    c.n_ciclos,
    c.toneladas_movidas,
    c.toneladas_mineral,
    c.ciclo_promedio_min
from disponibles d
left join ciclos c
  on c.mes = d.mes
 and c.equipo_id = d.equipo_id
 