-- stg_planta_turno: tratamiento por turno y concentradora, con el cobre fino calculado.
with fuente as (
    select * from {{ source('bronze', 'planta_turno') }}
),

tipado as (
    select
        try_to_date(fecha)                          as fecha,
        turno,
        concentradora_id,
        try_to_number(horas_operacion, 5, 2)        as horas_operacion,
        try_to_number(toneladas_tratadas, 12, 0)    as toneladas_tratadas,
        try_to_number(ley_alimentacion_pct, 6, 3)   as ley_alimentacion_pct,
        try_to_number(recuperacion_pct, 5, 2)       as recuperacion_pct,
        archivo_origen,
        cargado_en
    from fuente
)

select
    *,
    -- Ecuación base de la minería: cobre fino = tonelaje × ley × recuperación
    round(toneladas_tratadas * (ley_alimentacion_pct / 100) * (recuperacion_pct / 100), 2)
        as cobre_fino_t
from tipado
qualify row_number() over (partition by fecha, turno, concentradora_id order by cargado_en desc) = 1
