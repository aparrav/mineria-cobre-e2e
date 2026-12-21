-- 02_permisos_powerbi_mineria.sql
-- Lectura de MINERIA.GOLD para Power BI. Ejecutar como SECURITYADMIN.
USE ROLE SECURITYADMIN;

GRANT USAGE ON DATABASE MINERIA TO ROLE ROL_POWERBI;                        -- puede "ver" la base
GRANT USAGE ON SCHEMA MINERIA.GOLD TO ROLE ROL_POWERBI;                     -- solo el esquema GOLD
GRANT SELECT ON ALL TABLES IN SCHEMA MINERIA.GOLD TO ROLE ROL_POWERBI;      -- lee las tablas de hoy
-- dbt recrea las tablas gold en cada corrida: FUTURE TABLES mantiene el permiso
GRANT SELECT ON FUTURE TABLES IN SCHEMA MINERIA.GOLD TO ROLE ROL_POWERBI;

SHOW GRANTS TO ROLE ROL_POWERBI;                   -- debe incluir las filas de MINERIA
