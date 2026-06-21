# Notas técnicas

## Alcance

Este repositorio consolida las piezas construidas durante la Semana 04 del
bootcamp para formar una pipeline end-to-end metadata-driven en Databricks.

## Flujo

1. `01_widgets_parameterization.py`: patrones de parametrización.
2. `02_bronze_generic.py`: ingesta genérica para CSV, JSON, Parquet y Delta.
3. `03_bronze_orchestrator_yaml.py`: lectura de YAML y ejecución por fuente.
4. `04_silver_metadata_driven.py`: transformaciones Silver gobernadas por metadata.
5. `05_gold_report.py`: reporte diario de fraude.
6. `06_pipeline_master.py`: control de entorno y orquestación Bronze → Silver → Gold.

## Resultados observados en la ejecución original

- Ejecución validada en entornos `dev` y `prod`.
- Día con mayor fraude: 2013-10-19, con 51 transacciones fraudulentas.
- Tasa promedio diaria de fraude: 0.1031 %.
- Mes con mayor fraude: agosto, con 1.328 transacciones fraudulentas.
- Evaluación final del proyecto en el bootcamp: 98/100.

## Consideraciones para reutilizar el código

Los notebooks fueron exportados desde Databricks. Antes de ejecutarlos en otro
workspace se deben ajustar:

- Rutas de `/Workspace/Repos/<DATABRICKS_USER>/...`.
- Rutas de Unity Catalog Volumes.
- Catálogo y schemas disponibles.
- Parámetros de los Jobs.
- Nombres de notebooks después de importarlos.

Los archivos terminados en `.example.yml` y `.example.json` contienen valores
de referencia y no credenciales.
