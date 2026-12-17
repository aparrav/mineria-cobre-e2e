-- stg_plan_mensual: plan (presupuesto) mensual por concentradora, con el cobre fino planificado.
with fuente as (
    select * from {{ source('bronze', 'plan_mensual') }}
),

tipado as (
    select
        try_to_date(mes)                            as mes,
        concentradora_id,
        try_to_number(toneladas_plan, 14, 0)        as toneladas_plan,
        try_to_number(ley_plan_pct, 6, 3)           as ley_plan_pct,
        try_to_number(recuperacion_plan_pct, 5, 2)  as recuperacion_plan_pct,
        archivo_origen,
        cargado_en
    from fuente
)

select
    *,
    round(toneladas_plan * (ley_plan_pct / 100) * (recuperacion_plan_pct / 100), 2)
        as cobre_fino_plan_t
from tipado
-- El plan del mes se carga una vez por archivo mensual; nos quedamos con la versión más reciente
qualify row_number() over (partition by mes, concentradora_id order by cargado_en desc) = 1
