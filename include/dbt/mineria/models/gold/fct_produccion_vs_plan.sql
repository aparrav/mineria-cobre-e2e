-- fct_produccion_vs_plan: real vs plan por mes y concentradora, con la diferencia
-- explicada en tres causas. Ecuación base: cobre fino = tonelaje × ley × recuperación.

with real_mes as (
    select
        date_trunc('month', fecha)::date                         as mes,
        concentradora_id,
        count(distinct fecha)                                    as dias_con_dato,
        sum(toneladas_tratadas)                                  as t_real,
        sum(toneladas_tratadas * ley_alimentacion_pct / 100)     as cu_alimentado_t,  -- cobre que entró
        sum(cobre_fino_t)                                        as cu_real_t         -- cobre que salió
    from {{ ref('stg_planta_turno') }}
    group by 1, 2
),

real_kpi as (
    select
        *,
        cu_alimentado_t / nullif(t_real, 0)          as ley_real,   -- fracción (0,0062 = 0,62%)
        cu_real_t / nullif(cu_alimentado_t, 0)       as rec_real    -- fracción (0,86 = 86%)
    from real_mes
),

plan as (
    select
        mes,
        concentradora_id,
        toneladas_plan,
        ley_plan_pct / 100            as ley_plan,
        recuperacion_plan_pct / 100   as rec_plan,
        day(last_day(mes))            as dias_mes     -- 30 o 31
    from {{ ref('stg_plan_mensual') }}
),

unido as (
    select
        r.mes,
        r.concentradora_id,
        r.dias_con_dato,
        p.dias_mes,
        -- PLAN PRORRATEADO: si el mes tiene 14 días con datos, el plan se ajusta a 14/31
        p.toneladas_plan * r.dias_con_dato / p.dias_mes   as t_plan,
        p.ley_plan,
        p.rec_plan,
        r.t_real,
        r.ley_real,
        r.rec_real,
        r.cu_real_t
    from real_kpi r
    join plan p
      on p.mes = r.mes
     and p.concentradora_id = r.concentradora_id
)

select
    mes,
    concentradora_id,
    dias_con_dato,
    dias_mes,
    round(t_plan, 0)                                        as toneladas_plan,
    round(t_real, 0)                                        as toneladas_real,
    round(ley_plan * 100, 4)                                as ley_plan_pct,
    round(ley_real * 100, 4)                                as ley_real_pct,
    round(rec_plan * 100, 3)                                as recuperacion_plan_pct,
    round(rec_real * 100, 3)                                as recuperacion_real_pct,
    round(t_plan * ley_plan * rec_plan, 2)                  as cobre_fino_plan_t,
    round(cu_real_t, 2)                                     as cobre_fino_real_t,
    round(cu_real_t - t_plan * ley_plan * rec_plan, 2)      as diferencia_t,
    round(cu_real_t / nullif(t_plan * ley_plan * rec_plan, 0) * 100, 2)   as cumplimiento_pct,

    -- DESCOMPOSICIÓN DE LA DIFERENCIA (los tres efectos suman la diferencia total):
    -- 1) Tonelaje: cuánto cobre se ganó o perdió por tratar más o menos toneladas
    round((t_real - t_plan) * ley_plan * rec_plan, 2)       as efecto_tonelaje_t,
    -- 2) Ley: cuánto por un mineral más rico o más pobre que lo planificado
    round(t_real * (ley_real - ley_plan) * rec_plan, 2)     as efecto_ley_t,
    -- 3) Recuperación: cuánto por una planta que recuperó más o menos cobre
    round(t_real * ley_real * (rec_real - rec_plan), 2)     as efecto_recuperacion_t
from unido
