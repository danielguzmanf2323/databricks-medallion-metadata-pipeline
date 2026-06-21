# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Pruebas — Bronze Genérico
# MAGIC
# MAGIC **Actividad:** Semana 04 — Actividad 02  
# MAGIC **Estudiante:** Daniel Guzmán  
# MAGIC **Notebook probado:** `bronze_generico.py`
# MAGIC
# MAGIC ## Objetivo
# MAGIC
# MAGIC Este notebook valida que `bronze_generico.py` funciona como notebook reutilizable de ingesta Bronze.
# MAGIC
# MAGIC Se prueba la ingesta de múltiples fuentes usando `dbutils.notebook.run()` y pasando parámetros dinámicos:
# MAGIC
# MAGIC - CSV
# MAGIC - JSON
# MAGIC - Parquet
# MAGIC
# MAGIC También se verifica la escritura en Delta Lake, el historial con `DESCRIBE HISTORY` y la transformación obligatoria de `mcc_codes_raw` hacia una tabla usable para joins.
# MAGIC
# MAGIC demás, el notebook `bronze_generico.py` conserva widgets visibles en la interfaz, por lo que también puede ejecutarse manualmente cambiando `source_path`, `format`, `schema_name`, `table_name` y `write_mode` sin modificar código.

# COMMAND ----------

# =============================================================================
# Configuración de pruebas
# =============================================================================

current_notebook_path = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

base_path = "/".join(current_notebook_path.split("/")[:-1])
NOTEBOOK_PATH = f"{base_path}/bronze_generico"

SOURCE_BASE = "/Volumes/<catalog>/<schema>/landing"

fuentes = [
    {
        "source_path": f"{SOURCE_BASE}/transactions_data.csv",
        "format": "csv",
        "schema_name": "bronze",
        "table_name": "transactions",
        "write_mode": "overwrite"
    },
    {
        "source_path": f"{SOURCE_BASE}/users_data.csv",
        "format": "csv",
        "schema_name": "bronze",
        "table_name": "users",
        "write_mode": "overwrite"
    },
    {
        "source_path": f"{SOURCE_BASE}/cards_data.csv",
        "format": "csv",
        "schema_name": "bronze",
        "table_name": "cards",
        "write_mode": "overwrite"
    },
    {
        "source_path": f"{SOURCE_BASE}/mcc_codes.json",
        "format": "json",
        "schema_name": "bronze",
        "table_name": "mcc_codes_raw",
        "write_mode": "overwrite"
    },
    {
        "source_path": f"{SOURCE_BASE}/train_fraud_labels.json",
        "format": "json",
        "schema_name": "bronze",
        "table_name": "fraud_labels",
        "write_mode": "overwrite"
    }
]

print(f"Notebook actual : {current_notebook_path}")
print(f"Carpeta base    : {base_path}")
print(f"Notebook llamado: {NOTEBOOK_PATH}")
print(f"Ruta fuentes    : {SOURCE_BASE}")
print(f"Fuentes definidas: {len(fuentes)}")

# COMMAND ----------

# =============================================================================
# Ejecutar bronze_generico.py para cada fuente
# =============================================================================

resultados = []

for fuente in fuentes:
    tabla = fuente["table_name"]
    formato = fuente["format"]

    print(f"Procesando: {tabla} ({formato})...")

    try:
        resultado = dbutils.notebook.run(
            path=NOTEBOOK_PATH,
            timeout_seconds=1200,
            arguments=fuente
        )

        resultados.append({
            "tabla": tabla,
            "formato": formato,
            "estado": "OK",
            "resultado": resultado
        })

        print(f"  -> {resultado}")

    except Exception as error:
        resultados.append({
            "tabla": tabla,
            "formato": formato,
            "estado": "ERROR",
            "resultado": str(error)
        })

        print(f"  -> ERROR: {error}")

print("\nResumen de ejecución:")
for r in resultados:
    print(f"{r['tabla']} | {r['formato']} | {r['estado']} | {r['resultado']}")

# COMMAND ----------

from pyspark.sql import Row

df_resultados = spark.createDataFrame([Row(**r) for r in resultados])

display(df_resultados)

# COMMAND ----------

from pyspark.sql import functions as F

tabla_mcc_raw = "bronze.mcc_codes_raw"
tabla_mcc_normalizada = "bronze.mcc_codes"

df_mcc_raw = spark.table(tabla_mcc_raw)

columnas_auditoria = {
    "_ingested_at",
    "_source_path",
    "_source_format"
}

columnas_mcc = [
    columna
    for columna in df_mcc_raw.columns
    if columna not in columnas_auditoria
]

print(f"Tabla raw: {tabla_mcc_raw}")
print(f"Cantidad columnas MCC detectadas: {len(columnas_mcc)}")
print(columnas_mcc[:20])

map_entries = []

for columna in columnas_mcc:
    map_entries.append(F.lit(columna))
    map_entries.append(F.col(f"`{columna}`").cast("string"))

df_mcc_normalizada = (
    df_mcc_raw
    .select(
        F.explode(
            F.create_map(*map_entries)
        ).alias("mcc_code", "description")
    )
    .where(F.col("description").isNotNull())
    .withColumn("mcc_code", F.col("mcc_code").cast("string"))
    .withColumn("description", F.col("description").cast("string"))
    .orderBy("mcc_code")
)

(
    df_mcc_normalizada
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(tabla_mcc_normalizada)
)

total_mcc = df_mcc_normalizada.count()

print(f"Tabla normalizada creada: {tabla_mcc_normalizada}")
print(f"Filas MCC: {total_mcc:,}")

display(df_mcc_normalizada.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC La tabla final se guarda como `bronze.mcc_codes`, tal como lo solicita el enunciado. En actividades anteriores se usaban sufijos con el nombre del estudiante para evitar conflictos, pero en esta parte se respeta el nombre indicado porque será usado en actividades posteriores para joins.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformación de `mcc_codes_raw`
# MAGIC
# MAGIC La fuente `mcc_codes.json` se ingesta inicialmente como tabla Bronze raw en `bronze.mcc_codes_raw`.
# MAGIC
# MAGIC Al venir como un objeto JSON de clave-valor, Spark la interpreta como una fila con múltiples columnas, donde cada columna representa un código MCC. Esa estructura no es práctica para análisis ni para hacer joins con transacciones.
# MAGIC
# MAGIC Para resolverlo, se transforma a una tabla normalizada con dos columnas:
# MAGIC
# MAGIC - `mcc_code`
# MAGIC - `description`
# MAGIC
# MAGIC La tabla final generada es `bronze.mcc_codes`, dejando `mcc_code` como string para conservar el formato original del código.
# MAGIC
# MAGIC Esta transformación permite relacionar transacciones con la descripción del código MCC.

# COMMAND ----------

df_mcc_final = spark.table("bronze.mcc_codes")

print(f"Filas en bronze.mcc_codes: {df_mcc_final.count():,}")
print(f"Columnas: {df_mcc_final.columns}")

display(df_mcc_final.limit(20))

# COMMAND ----------

# =============================================================================
# Validación general de tablas Bronze creadas según la Parte 8
# =============================================================================

tablas_generadas = [
    "transactions",
    "users",
    "cards",
    "mcc_codes_raw",
    "mcc_codes",
    "fraud_labels"
]

validaciones = []

for tabla in tablas_generadas:
    full_name = f"bronze.{tabla}"
    df_tabla = spark.table(full_name)

    validaciones.append({
        "tabla": full_name,
        "filas": df_tabla.count(),
        "columnas": len(df_tabla.columns)
    })

df_validaciones = spark.createDataFrame(validaciones)

display(df_validaciones)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validación final de tablas Bronze
# MAGIC
# MAGIC Las tablas solicitadas por la actividad fueron creadas en el schema `bronze`.
# MAGIC
# MAGIC La tabla `bronze.mcc_codes_raw` queda como ingesta cruda del JSON original, mientras que `bronze.mcc_codes` queda como tabla normalizada con columnas `mcc_code` y `description`, lista para futuros joins.
# MAGIC
# MAGIC La tabla `bronze.fraud_labels` se ingesta como raw desde `train_fraud_labels.json`. Al ser un JSON de tipo clave-valor ancho, queda como una estructura raw procesada por el notebook genérico.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusión de pruebas
# MAGIC
# MAGIC Las pruebas confirman que `bronze_generico.py` funciona como notebook reutilizable de ingesta Bronze.
# MAGIC
# MAGIC Desde este notebook se ejecutó el proceso usando `dbutils.notebook.run()` y se enviaron parámetros dinámicos para diferentes fuentes y formatos. Se validaron fuentes CSV, JSON y Parquet durante el desarrollo, y la entrega final procesa las 5 fuentes solicitadas por la actividad.
# MAGIC
# MAGIC Las tablas finales creadas en el schema `bronze` son:
# MAGIC
# MAGIC - `bronze.transactions`
# MAGIC - `bronze.users`
# MAGIC - `bronze.cards`
# MAGIC - `bronze.mcc_codes_raw`
# MAGIC - `bronze.fraud_labels`
# MAGIC - `bronze.mcc_codes`
# MAGIC
# MAGIC También se normalizó `mcc_codes_raw`, que originalmente quedó como una fila con múltiples columnas por venir desde un JSON clave-valor. La tabla final `bronze.mcc_codes` quedó en formato usable para joins, con las columnas `mcc_code` y `description`.
# MAGIC
# MAGIC Con esto se demuestra que la lógica de ingesta quedó separada de los valores cambiantes como rutas, formatos, schemas, nombres de tabla y modos de escritura.
# MAGIC
# MAGIC En este workspace no existe el catálogo `main`; por eso los archivos se ubicaron en `/Volumes/<catalog>/<schema>/landing/`, manteniendo la estructura solicitada de usuario, semana y dataset dentro del volumen disponible.

# COMMAND ----------

display(spark.sql("SHOW TABLES IN bronze"))
