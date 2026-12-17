-- stg_ciclos_flota: un registro por viaje de camión, con tipos correctos.
with fuente as (
    select * from {{ source('bronze', 'ciclos_flota') }}
),

tipado as (
    select
        ciclo_id,
        try_to_date(fecha)                        as fecha,
        turno,
        equipo_id,
        pala_id,
        try_to_timestamp_ntz(inicio)              as inicio,
        try_to_timestamp_ntz(fin)                 as fin,
        datediff('minute', try_to_timestamp_ntz(inicio),
                           try_to_timestamp_ntz(fin))   as duracion_min,   -- duración del ciclo
        origen,
        destino,
        material,
        try_to_number(toneladas, 10, 1)           as toneladas,
        try_to_number(ley_cu_pct, 6, 3)           as ley_cu_pct,      -- NULL para estéril
        archivo_origen,
        cargado_en
    from fuente
)

select * from tipado
-- Si un ciclo llegara repetido, nos quedamos con la carga más reciente
qualify row_number() over (partition by ciclo_id order by cargado_en desc) = 1
