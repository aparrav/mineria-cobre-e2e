-- Disponibilidad y utilización son porcentajes: deben estar entre 0 y 100.
select *
from {{ ref('fct_kpi_flota') }}
where disponibilidad_pct not between 0 and 100
   or utilizacion_pct not between 0 and 100
   