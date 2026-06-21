# Databricks notebook source
# MAGIC %md
# MAGIC # Actividad 02 — Semana 04: Notebook Bronze Genérico
# MAGIC
# MAGIC **Estudiante:** Daniel Guzmán  
# MAGIC **Notebook:** `bronze_generico.py`  
# MAGIC **Propósito:** Ingestar cualquier archivo de datos en la capa Bronze usando Delta Lake.
# MAGIC
# MAGIC ## Interfaz del notebook
# MAGIC
# MAGIC Este notebook funciona como un componente reutilizable de ingesta. Recibe parámetros por `dbutils.widgets`, lee la fuente según el formato indicado, agrega metadatos de auditoría, escribe en una tabla Delta y retorna un resultado legible con `dbutils.notebook.exit()`.
# MAGIC
# MAGIC ```text
# MAGIC =============================================================================
# MAGIC NOTEBOOK: bronze_generico
# MAGIC PROPÓSITO: Ingestar cualquier archivo de datos en la capa Bronze (Delta Lake)
# MAGIC
# MAGIC PARÁMETROS (via dbutils.widgets):
# MAGIC   source_path    : str  — Ruta al archivo fuente (Volumes, FileStore, DBFS)
# MAGIC   format         : str  — Formato: csv | json | parquet | delta
# MAGIC   schema_name    : str  — Schema de destino (ej: bronze, bronze_dev)
# MAGIC   table_name     : str  — Nombre de la tabla Delta de destino
# MAGIC   write_mode     : str  — Modo: overwrite | append
# MAGIC
# MAGIC RETORNA (via dbutils.notebook.exit):
# MAGIC   str — "OK: <schema>.<tabla> | <n> filas | modo=<write_mode>"
# MAGIC   str — "ERROR: <mensaje>" si falla
# MAGIC
# MAGIC VERSIÓN: 1.0.0
# MAGIC =============================================================================
# MAGIC

# COMMAND ----------


## Celda 2 — Widgets y lectura de parámetros

# =============================================================================
# NOTEBOOK: bronze_generico
# PROPÓSITO: Ingestar cualquier archivo de datos en la capa Bronze (Delta Lake)
#
# PARÁMETROS (via dbutils.widgets):
#   source_path    : str  — Ruta al archivo fuente (Volumes, FileStore, DBFS)
#   format         : str  — Formato: csv | json | parquet | delta
#   schema_name    : str  — Schema de destino (ej: bronze, bronze_dev)
#   table_name     : str  — Nombre de la tabla Delta de destino
#   write_mode     : str  — Modo: overwrite | append
#
# RETORNA (via dbutils.notebook.exit):
#   str — "OK: <schema>.<tabla> | <n> filas | modo=<write_mode>"
#   str — "ERROR: <mensaje>" si falla
# =============================================================================

dbutils.widgets.removeAll()

dbutils.widgets.text(
    name="source_path",
    defaultValue="/Volumes/<catalog>/<schema>/landing/transactions_data.csv",
    label="Ruta del archivo fuente"
)

dbutils.widgets.dropdown(
    name="format",
    defaultValue="csv",
    choices=["csv", "json", "parquet", "delta"],
    label="Formato"
)

dbutils.widgets.combobox(
    name="schema_name",
    defaultValue="bronze_dev",
    choices=["bronze", "bronze_dev", "silver", "gold"],
    label="Schema de destino"
)

dbutils.widgets.text(
    name="table_name",
    defaultValue="transactions",
    label="Tabla de destino"
)

dbutils.widgets.dropdown(
    name="write_mode",
    defaultValue="overwrite",
    choices=["overwrite", "append"],
    label="Modo de escritura"
)

# Leer todos los parámetros
source_path = dbutils.widgets.get("source_path")
file_format = dbutils.widgets.get("format")
schema_name = dbutils.widgets.get("schema_name")
table_name = dbutils.widgets.get("table_name")
write_mode = dbutils.widgets.get("write_mode")

full_table = f"{schema_name}.{table_name}"

print("=" * 60)
print("BRONZE GENERICO — Parámetros recibidos")
print(f"  source_path : {source_path}")
print(f"  format      : {file_format}")
print(f"  destino     : {full_table}")
print(f"  write_mode  : {write_mode}")
print("=" * 60)

# COMMAND ----------

# =============================================================================
# Parte 3 — Crear schema si no existe y validar parámetros
# =============================================================================

formatos_soportados = ["csv", "json", "parquet", "delta"]
modos_soportados = ["overwrite", "append"]

if file_format not in formatos_soportados:
    raise ValueError(
        f"Formato no soportado: '{file_format}'. "
        f"Formatos permitidos: {formatos_soportados}"
    )

if write_mode not in modos_soportados:
    raise ValueError(
        f"Modo de escritura no soportado: '{write_mode}'. "
        f"Modos permitidos: {modos_soportados}"
    )

if not schema_name or not table_name:
    raise ValueError("schema_name y table_name no pueden estar vacíos.")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")

print(f"Schema '{schema_name}' listo.")
print("Parámetros validados correctamente.")

# COMMAND ----------

# =============================================================================
# Parte 4 — Leer archivo según el formato
# =============================================================================

from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType

def leer_fuente(source_path: str, file_format: str):
    """
    Lee una fuente desde el path indicado usando el formato especificado.

    Para JSON se intenta una lectura estándar. Si el archivo genera un schema
    demasiado ancho, se usa una lectura alternativa como mapa clave-valor.
    Esto evita errores con archivos JSON que vienen como objetos planos grandes.
    """
    if file_format == "csv":
        df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .option("encoding", "UTF-8")
            .load(source_path)
        )

    elif file_format == "json":
        try:
            df = (
                spark.read
                .format("json")
                .option("multiLine", "true")
                .load(source_path)
            )

            # Forzar una acción pequeña para detectar errores de schema ancho.
            _ = len(df.columns)

        except Exception as error:
            print("Lectura JSON estándar falló.")
            print(f"Motivo: {error}")
            print("Se aplicará lectura alternativa como mapa clave-valor.")

            df_texto = (
                spark.read
                .format("text")
                .load(source_path)
            )

            json_string = (
                df_texto
                .agg(F.concat_ws("", F.collect_list("value")).alias("json_string"))
            )

            df = (
                json_string
                .select(
                    F.from_json(
                        F.col("json_string"),
                        MapType(StringType(), StringType())
                    ).alias("json_map")
                )
                .select(
                    F.explode("json_map").alias("json_key", "json_value")
                )
            )

    elif file_format == "parquet":
        df = (
            spark.read
            .format("parquet")
            .load(source_path)
        )

    elif file_format == "delta":
        df = (
            spark.read
            .format("delta")
            .load(source_path)
        )

    else:
        raise ValueError(
            f"Formato no soportado: '{file_format}'. "
            "Use: csv, json, parquet, delta."
        )

    return df


df = leer_fuente(source_path, file_format)

total_filas_leidas = df.count()
total_columnas_leidas = len(df.columns)

print(f"Filas leídas       : {total_filas_leidas:,}")
print(f"Columnas leídas    : {total_columnas_leidas}")
print(f"Columnas detectadas: {df.columns}")

df.printSchema()

display(df.limit(10))

# COMMAND ----------

# =============================================================================
# Parte 5 — Agregar metadatos de auditoría
# =============================================================================

from pyspark.sql.functions import current_timestamp, lit

df_con_metadata = (
    df
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_path", lit(source_path))
    .withColumn("_source_format", lit(file_format))
)

print("Columnas de metadatos agregadas:")
print("- _ingested_at")
print("- _source_path")
print("- _source_format")

display(df_con_metadata.limit(10))

# COMMAND ----------

# =============================================================================
# Parte 6 — Escribir en Delta Lake
# =============================================================================

(
    df_con_metadata
    .write
    .format("delta")
    .mode(write_mode)
    .saveAsTable(full_table)
)

print(f"Tabla escrita: {full_table}")
print(f"Modo usado:    {write_mode}")

# COMMAND ----------

# Verificación post-escritura
df_verificado = spark.table(full_table)

total_filas_tabla = df_verificado.count()

print(f"Filas en {full_table}: {total_filas_tabla:,}")
print(f"Columnas en {full_table}: {len(df_verificado.columns)}")

display(df_verificado.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación DESCRIBE HISTORY
# MAGIC
# MAGIC `DESCRIBE HISTORY` permite revisar el historial transaccional de una tabla Delta.
# MAGIC
# MAGIC Algunos campos importantes que aparecen son:
# MAGIC
# MAGIC - `version`: número de versión de la tabla Delta.
# MAGIC - `timestamp`: momento en que ocurrió la operación.
# MAGIC - `userName`: usuario que ejecutó la operación.
# MAGIC - `operation`: tipo de operación realizada, por ejemplo `CREATE OR REPLACE TABLE AS SELECT`, `WRITE` u `OVERWRITE`.
# MAGIC - `operationParameters`: parámetros usados en la operación.
# MAGIC - `isolationLevel`: nivel de aislamiento transaccional.
# MAGIC - `isBlindAppend`: indica si la operación fue un append sin leer datos existentes.
# MAGIC - `operationMetrics`: métricas de la operación, como número de archivos, filas o bytes escritos.
# MAGIC
# MAGIC Después de ejecutar el notebook dos veces con `write_mode = overwrite`, la tabla conserva más de una versión en el historial Delta. Cada ejecución genera una nueva versión, lo que permite auditar cambios y consultar estados anteriores de la tabla.

# COMMAND ----------

# =============================================================================
# Parte 7 — Retornar resultado del notebook
# =============================================================================

n_filas = df_con_metadata.count()

resultado = f"OK: {full_table} | {n_filas:,} filas | modo={write_mode}"

print(resultado)

dbutils.notebook.exit(resultado)

# COMMAND ----------


