-- La suma de los tres efectos debe explicar la diferencia total con el plan.
-- Tolerancia de 0,05 t por el redondeo de cada columna.
select *
from {{ ref('fct_produccion_vs_plan') }}
where abs(diferencia_t - (efecto_tonelaje_t + efecto_ley_t + efecto_recuperacion_t)) > 0.05
