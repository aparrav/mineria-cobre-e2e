{#-
  Por defecto dbt arma el esquema como <esquema_del_perfil>_<esquema_custom> (ej: SILVER_SILVER).
  Esta macro reemplaza ese comportamiento: si el modelo define +schema, se usa EXACTO.
-#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
