-- stg_estados_equipo: tramos de tiempo por estado de cada camión (base de disponibilidad y MTBF).
with fuente as (
    select * from {{ source('bronze', 'estados_equipo') }}
)

select
    try_to_date(fecha)              as fecha,
    equipo_id,
    try_to_timestamp_ntz(inicio)    as inicio,
    try_to_timestamp_ntz(fin)       as fin,
    estado,
    try_to_number(minutos)          as minutos,
    archivo_origen,
    cargado_en
from fuente
-- Un equipo no puede tener dos tramos que empiecen en el mismo instante
qualify row_number() over (partition by equipo_id, inicio order by cargado_en desc) = 1
