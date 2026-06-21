# Parámetros en Spark puro — Alternativas a dbutils.widgets

**Actividad:** Semana 04 — Actividad 01
**Estudiante:** Daniel Guzmán

## Objetivo

`dbutils.widgets` es una funcionalidad propia de Databricks para parametrizar notebooks desde la interfaz, Jobs u otros notebooks.

Sin embargo, en Spark puro o en ejecuciones fuera de Databricks también existen formas de evitar valores quemados en el código. Algunas alternativas comunes son:

* `spark.conf.get()`
* variables de entorno con `os.getenv()`
* argumentos enviados con `spark-submit`

El objetivo de estas alternativas es el mismo: cambiar rutas, tablas, formatos o ambientes sin editar directamente el código fuente.

---

## 1. Parámetros usando `spark.conf.get()`

En Spark se pueden enviar configuraciones al contexto de ejecución y leerlas dentro del código con `spark.conf.get()`.

Ejemplo:

```python
source_path = spark.conf.get(
    "pipeline.source_path",
    "/Volumes/workspace/default/week_2_daniel/transactions_data.csv"
)

file_format = spark.conf.get(
    "pipeline.file_format",
    "csv"
)

target_table = spark.conf.get(
    "pipeline.target_table",
    "bronze_dev.transactions_widgets_daniel_guzman"
)
```

Luego esos valores se usan en la lectura y escritura:

```python
df = (
    spark.read
    .format(file_format)
    .option("header", "true")
    .option("inferSchema", "true")
    .load(source_path)
)

df.write.mode("overwrite").saveAsTable(target_table)
```

Esta alternativa es útil cuando la ejecución se controla desde configuraciones del SparkSession o desde una plataforma que permite inyectar propiedades a Spark.

---

## 2. Parámetros usando variables de entorno con `os.getenv()`

Otra forma de evitar valores quemados es leer variables de entorno del sistema operativo.

Ejemplo:

```python
import os

environment = os.getenv("ENVIRONMENT", "dev")
source_path = os.getenv(
    "SOURCE_PATH",
    "/Volumes/workspace/default/week_2_daniel/transactions_data.csv"
)
table_name = os.getenv("TABLE_NAME", "transactions")
```

Después se puede usar un mapa de schemas según ambiente:

```python
schema_map = {
    "dev": "bronze_dev",
    "prod": "bronze"
}

target_schema = schema_map[environment]
full_table_name = f"{target_schema}.{table_name}"
```

Esta opción es común cuando los procesos se ejecutan desde contenedores, servidores, pipelines CI/CD o herramientas externas de orquestación.

---

## 3. Parámetros usando `spark-submit`

En Spark fuera de Databricks, una aplicación puede recibir argumentos desde línea de comandos usando `spark-submit`.

Ejemplo de ejecución:

```bash
spark-submit bronze_ingestion.py \
  --source_path /data/raw/transactions_data.csv \
  --file_format csv \
  --schema_name bronze_dev \
  --table_name transactions \
  --write_mode overwrite
```

Dentro del script se pueden leer esos argumentos con `argparse`:

```python
import argparse

parser = argparse.ArgumentParser()

parser.add_argument("--source_path", required=True)
parser.add_argument("--file_format", default="csv")
parser.add_argument("--schema_name", default="bronze_dev")
parser.add_argument("--table_name", required=True)
parser.add_argument("--write_mode", default="overwrite")

args = parser.parse_args()

full_table_name = f"{args.schema_name}.{args.table_name}"
```

Luego se usan los parámetros en la lógica Spark:

```python
df = (
    spark.read
    .format(args.file_format)
    .option("header", "true")
    .option("inferSchema", "true")
    .load(args.source_path)
)

df.write.mode(args.write_mode).saveAsTable(full_table_name)
```

Este patrón es muy usado en aplicaciones Spark productivas que se ejecutan como jobs independientes.

---

## Comparación con `dbutils.widgets`

| Alternativa        | Contexto principal                      | Ventaja                                                         |
| ------------------ | --------------------------------------- | --------------------------------------------------------------- |
| `dbutils.widgets`  | Databricks notebooks                    | Fácil de usar desde interfaz, Jobs y notebooks orquestadores    |
| `spark.conf.get()` | Spark / Databricks / Jobs configurables | Permite centralizar parámetros en configuraciones Spark         |
| `os.getenv()`      | Contenedores, servidores, CI/CD         | Se integra bien con variables de entorno del sistema            |
| `spark-submit`     | Spark standalone o clusters externos    | Permite ejecutar scripts parametrizados desde línea de comandos |

---

## Conclusión

`dbutils.widgets` es la opción natural cuando se trabaja en notebooks de Databricks, especialmente si los parámetros vienen desde la interfaz, un Job o `dbutils.notebook.run()`.

En Spark puro, alternativas como `spark.conf.get()`, `os.getenv()` y `spark-submit` permiten aplicar el mismo principio de ingeniería: evitar valores quemados y hacer que el código sea reutilizable en distintos entornos.

La idea central no cambia: las rutas, formatos, schemas, tablas y modos de escritura deben llegar como parámetros, no quedar escritos de forma fija dentro de la lógica del pipeline.
