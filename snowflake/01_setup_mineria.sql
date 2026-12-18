-- =====================================================================
-- 01_setup_mineria.sql - Infraestructura del proyecto mineria-cobre-e2e
-- Ejecutar en Snowsight con el rol SYSADMIN (dueño de bases y esquemas).
-- Es idempotente: se puede ejecutar varias veces sin romper nada.
-- =====================================================================
USE ROLE SYSADMIN;

-- Base de datos y capas de la arquitectura medallón
CREATE DATABASE IF NOT EXISTS MINERIA COMMENT = 'Proyecto mineria-cobre-e2e';
CREATE SCHEMA IF NOT EXISTS MINERIA.BRONZE COMMENT = 'Datos crudos, tal cual llegan';
CREATE SCHEMA IF NOT EXISTS MINERIA.SILVER COMMENT = 'Datos limpios y tipados';
CREATE SCHEMA IF NOT EXISTS MINERIA.GOLD   COMMENT = 'KPIs para el negocio';

USE SCHEMA MINERIA.BRONZE;

-- Formato de archivo: le explica a Snowflake cómo leer nuestros CSV
CREATE FILE FORMAT IF NOT EXISTS FF_CSV_MINA
  TYPE = CSV
  PARSE_HEADER = TRUE                     -- usa la 1ra fila como nombres de columna
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'      -- textos entre comillas, si los hubiera
  EMPTY_FIELD_AS_NULL = TRUE              -- campo vacío (ley del estéril) -> NULL
  ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE; -- la tabla tiene 2 columnas extra de control

-- Stage interno: "carpeta" dentro de Snowflake donde PUT deja los archivos
CREATE STAGE IF NOT EXISTS STG_MINA
  FILE_FORMAT = FF_CSV_MINA
  COMMENT = 'Archivos CSV del simulador minero';

-- Tablas bronce: todo VARCHAR (crudo). Los tipos se convierten en SILVER.
-- archivo_origen y cargado_en sirven para trazabilidad: de dónde y cuándo llegó cada fila.
CREATE TABLE IF NOT EXISTS CICLOS_FLOTA (
  ciclo_id VARCHAR, fecha VARCHAR, turno VARCHAR, equipo_id VARCHAR, pala_id VARCHAR,
  inicio VARCHAR, fin VARCHAR, origen VARCHAR, destino VARCHAR, material VARCHAR,
  toneladas VARCHAR, ley_cu_pct VARCHAR,
  archivo_origen VARCHAR, cargado_en TIMESTAMP_LTZ
);

CREATE TABLE IF NOT EXISTS ESTADOS_EQUIPO (
  fecha VARCHAR, equipo_id VARCHAR, inicio VARCHAR, fin VARCHAR, estado VARCHAR, minutos VARCHAR,
  archivo_origen VARCHAR, cargado_en TIMESTAMP_LTZ
);

CREATE TABLE IF NOT EXISTS PLANTA_TURNO (
  fecha VARCHAR, turno VARCHAR, concentradora_id VARCHAR, horas_operacion VARCHAR,
  toneladas_tratadas VARCHAR, ley_alimentacion_pct VARCHAR, recuperacion_pct VARCHAR,
  archivo_origen VARCHAR, cargado_en TIMESTAMP_LTZ
);

CREATE TABLE IF NOT EXISTS PLAN_MENSUAL (
  mes VARCHAR, concentradora_id VARCHAR, toneladas_plan VARCHAR,
  ley_plan_pct VARCHAR, recuperacion_plan_pct VARCHAR,
  archivo_origen VARCHAR, cargado_en TIMESTAMP_LTZ
);

-- ---------------------------------------------------------------------
-- Permisos mínimos para ROL_AIRFLOW (rol que usa Airflow)
-- ---------------------------------------------------------------------
GRANT USAGE ON DATABASE MINERIA TO ROLE ROL_AIRFLOW;

-- BRONZE: solo puede subir archivos (WRITE), leerlos (READ) e insertar con COPY
GRANT USAGE ON SCHEMA MINERIA.BRONZE TO ROLE ROL_AIRFLOW;
GRANT USAGE ON FILE FORMAT MINERIA.BRONZE.FF_CSV_MINA TO ROLE ROL_AIRFLOW;
GRANT READ, WRITE ON STAGE MINERIA.BRONZE.STG_MINA TO ROLE ROL_AIRFLOW;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA MINERIA.BRONZE TO ROLE ROL_AIRFLOW;

-- SILVER y GOLD: puede crear tablas y vistas (las construirá dbt más adelante)
GRANT USAGE, CREATE TABLE, CREATE VIEW ON SCHEMA MINERIA.SILVER TO ROLE ROL_AIRFLOW;
GRANT USAGE, CREATE TABLE, CREATE VIEW ON SCHEMA MINERIA.GOLD   TO ROLE ROL_AIRFLOW;

-- Verificación
SHOW GRANTS TO ROLE ROL_AIRFLOW;
