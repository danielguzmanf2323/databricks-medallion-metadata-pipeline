# Databricks Medallion Metadata-Driven Pipeline

Pipeline end-to-end desarrollada en Databricks con arquitectura Medallion,
notebooks parametrizados, configuración YAML y orquestación con Databricks Jobs.

## Objetivo

Procesar un dataset de transacciones financieras mediante tres capas:

- **Bronze:** ingesta genérica y auditable desde múltiples formatos.
- **Silver:** limpieza y transformación controlada por metadata.
- **Gold:** agregados diarios de fraude para consumo analítico.

La misma implementación soporta `dev` y `prod` mediante parámetros, sin duplicar
la lógica de negocio.

## Tecnologías

- Databricks
- PySpark
- Spark SQL
- Delta Lake
- YAML
- Databricks Jobs
- `dbutils.widgets`
- Unity Catalog Volumes

## Arquitectura

```text
Fuentes CSV / JSON
        │
        ▼
Bronze genérico
        │
        ▼
Orquestador YAML
        │
        ▼
Silver metadata-driven
        │
        ▼
Gold: reporte_fraude_diario
        │
        ▼
Consultas y análisis
```

## Estructura

```text
notebooks/
  01_widgets_parameterization.py
  02_bronze_generic.py
  03_bronze_orchestrator_yaml.py
  04_silver_metadata_driven.py
  05_gold_report.py
  06_pipeline_master.py
config/
  bronze_config.example.yml
  silver_config.example.yml
jobs/
  job_definition.example.json
  bronze_silver_job.example.json
examples/
docs/
screenshots/
```

## Características principales

- Widgets para controlar entorno, fuentes, formatos y destinos.
- Notebook Bronze reutilizable para CSV, JSON, Parquet y Delta.
- Auditoría mediante columnas de ingesta y archivo fuente.
- Configuración centralizada en YAML.
- Transformaciones Silver definidas por metadata.
- Job Bronze → Silver → Gold con dependencias explícitas.
- Verificación de tablas y conteos en `dev` y `prod`.
- Análisis diario y mensual de fraude.

## Resultados de la ejecución original

- Día con mayor fraude: **2013-10-19**, con **51** transacciones fraudulentas.
- Tasa promedio diaria de fraude: **0,1031 %**.
- Mes con mayor fraude: **agosto**, con **1.328** transacciones fraudulentas.
- Evaluación del proyecto: **98/100**.

## Uso en otro workspace

1. Importar los archivos de `notebooks/` en Databricks.
2. Copiar los `.example.yml` y ajustar catálogo, schema y rutas de Volumes.
3. Reemplazar `<DATABRICKS_USER>` en los JSON de `jobs/`.
4. Crear o importar el Job.
5. Ejecutar primero con `environment=dev`.
6. Validar las tablas y luego ejecutar con `environment=prod`.

> Los archivos públicos contienen rutas y usuarios genéricos. No incluyen
> credenciales, tokens ni secretos.

## Evidencias

Las capturas de `screenshots/` documentan la ejecución por capas, la comparación
entre entornos y los resultados del análisis de fraude.

## Autor

Daniel Fernando Guzmán Mejía
