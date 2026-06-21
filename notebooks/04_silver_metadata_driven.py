# Databricks notebook source
# MAGIC %md
# MAGIC # Actividad 04 — Semana 04: Silver metadata-driven y Databricks Jobs
# MAGIC
# MAGIC **Estudiante:** Daniel Guzmán  
# MAGIC **Tema:** Transformaciones declarativas desde YAML + Databricks Jobs  
# MAGIC **Notebook:** `silver_metadata_daniel_guzman`  
# MAGIC **Configuración:** `silver_config_daniel_guzman.yml`
# MAGIC
# MAGIC ## Objetivo
# MAGIC
# MAGIC Este notebook implementa una capa Silver metadata-driven.
# MAGIC
# MAGIC La lógica de transformación no queda quemada directamente en el código.  
# MAGIC Las reglas de renombrado, casteo, columnas derivadas, columnas a eliminar y metadatos se leen desde un archivo YAML.
# MAGIC
# MAGIC El flujo de la actividad es:
# MAGIC
# MAGIC 1. Leer configuración Silver desde YAML.
# MAGIC 2. Aplicar transformaciones declarativas.
# MAGIC 3. Crear tablas Silver.
# MAGIC 4. Ejecutar el proceso para todas las tablas configuradas.
# MAGIC 5. Encadenar Bronze → Silver mediante un Databricks Job.
# MAGIC 6. Exportar la definición del Job como JSON.
# MAGIC 7. Documentar reflexión y evidencia de ejecución.

# COMMAND ----------

# =============================================================================
# Inspección inicial de schemas y tablas disponibles
# =============================================================================

schemas_a_revisar = ["bronze", "bronze_dev", "silver", "silver_dev"]

for schema in schemas_a_revisar:
    print("=" * 80)
    print(f"Schema revisado: {schema}")

    try:
        # Crear el schema si no existe para evitar fallos rojos en la inspección.
        # Esto también deja listo silver_dev para pruebas si se requiere.
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

        df_tablas = spark.sql(f"SHOW TABLES IN {schema}")
        display(df_tablas)

    except Exception as error:
        print(f"No fue posible consultar o crear el schema {schema}: {error}")

# COMMAND ----------

# =============================================================================
# Inspección de columnas reales para construir silver_config_daniel_guzman.yml
# =============================================================================

tablas_bronze_base = [
    "bronze.transactions",
    "bronze.users",
    "bronze.cards",
    "bronze.mcc_codes",
    "bronze.fraud_labels"
]

for tabla in tablas_bronze_base:
    print("=" * 100)
    print(f"Tabla: {tabla}")

    try:
        df_tmp = spark.table(tabla)

        print(f"Filas: {df_tmp.count():,}")
        print(f"Columnas ({len(df_tmp.columns)}): {df_tmp.columns}")
        df_tmp.printSchema()

        display(df_tmp.limit(5))

    except Exception as error:
        print(f"No fue posible leer {tabla}: {error}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 1 — Leer el YAML Silver
# MAGIC
# MAGIC Para evitar conflictos con el archivo compartido `semana_04/configs/silver_config.yml`, esta actividad usa una copia personal del YAML:
# MAGIC
# MAGIC `silver_config_daniel_guzman.yml`
# MAGIC
# MAGIC El notebook resuelve dinámicamente la ubicación del repositorio y construye el path al YAML sin quemar una ruta absoluta del workspace.

# COMMAND ----------

# =============================================================================
# Parte 1 — Leer el YAML Silver
# =============================================================================

import os
import yaml

def get_widget_or_default_safe(widget_name: str, default_value: str) -> str:
    try:
        value = dbutils.widgets.get(widget_name)
    except Exception:
        dbutils.widgets.text(widget_name, default_value)
        value = dbutils.widgets.get(widget_name)

    value = value.strip()
    return value if value != "" else default_value


environment = get_widget_or_default_safe("environment", "dev").lower()

if environment not in ["dev", "prod"]:
    raise ValueError(
        f"Environment inválido: {environment}. Valores permitidos: dev | prod"
    )

default_bronze_schema = "bronze_dev" if environment == "dev" else "bronze"
default_silver_schema = "silver_dev" if environment == "dev" else "silver"

bronze_schema = get_widget_or_default_safe("bronze_schema", default_bronze_schema)
silver_schema = get_widget_or_default_safe("silver_schema", default_silver_schema)
config_path_param = get_widget_or_default_safe("config_path", "")

notebook_path = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

marker = "/semana_04/"

if marker not in notebook_path:
    raise ValueError(
        "No fue posible resolver el root del repositorio. "
        "El notebook no parece estar dentro de la carpeta semana_04."
    )

repo_root = notebook_path.split(marker)[0]

config_relative_path = (
    "semana_04/actividades/actividad_04/daniel_guzman/"
    "silver_config_daniel_guzman.yml"
)

config_path = (
    config_path_param
    if config_path_param != ""
    else f"/Workspace{repo_root}/{config_relative_path}"
)

print("=" * 80)
print("LECTURA CONFIG SILVER")
print("=" * 80)
print(f"Notebook actual : {notebook_path}")
print(f"Repo root       : {repo_root}")
print(f"YAML Silver     : {config_path}")
print(f"Environment     : {environment}")
print(f"Bronze schema   : {bronze_schema}")
print(f"Silver schema   : {silver_schema}")
print("=" * 80)

with open(config_path, "r", encoding="utf-8") as file:
    silver_config = yaml.safe_load(file)

silver_config["pipeline"]["environment"] = environment
silver_config["pipeline"]["source_schema"] = bronze_schema
silver_config["pipeline"]["destination_schema"] = silver_schema

tablas = silver_config["tables"]

for tabla_config in tablas:
    source_table_name = tabla_config["source"].split(".")[-1]
    destination_table_name = tabla_config["destination"].split(".")[-1]

    tabla_config["source"] = f"{bronze_schema}.{source_table_name}"
    tabla_config["destination"] = f"{silver_schema}.{destination_table_name}"

print("Configuración Silver cargada correctamente")
print(f"Pipeline: {silver_config['pipeline']['name']}")
print(f"Source schema: {silver_config['pipeline']['source_schema']}")
print(f"Destination schema: {silver_config['pipeline']['destination_schema']}")
print(f"Tablas Silver a procesar: {[tabla['name'] for tabla in tablas]}")

print("=" * 80)
print("FUENTES Y DESTINOS SILVER")
print("=" * 80)

for tabla_config in tablas:
    print(f"{tabla_config['name']} | {tabla_config['source']} -> {tabla_config['destination']}")

print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 — Función: aplicar renames
# MAGIC
# MAGIC La función `aplicar_renames()` recibe un DataFrame y una lista de renombrados desde el YAML.
# MAGIC
# MAGIC Cada regla tiene la forma:
# MAGIC
# MAGIC - `from`: nombre original de la columna
# MAGIC - `to`: nuevo nombre de la columna
# MAGIC
# MAGIC Esto permite cambiar nombres de columnas sin modificar la lógica del notebook.

# COMMAND ----------

# =============================================================================
# Parte 2 — Función: aplicar renames
# =============================================================================

def aplicar_renames(df, renames: list):
    """
    Aplica renombrados de columnas definidos como lista de dicts:
    {"from": columna_origen, "to": columna_destino}
    """
    for rename_rule in renames:
        columna_origen = rename_rule["from"]
        columna_destino = rename_rule["to"]

        if columna_origen in df.columns:
            df = df.withColumnRenamed(columna_origen, columna_destino)
            print(f"Rename aplicado: {columna_origen} -> {columna_destino}")
        else:
            print(f"Advertencia: columna '{columna_origen}' no existe. No se renombra.")

    return df


# Prueba con transactions
tabla_transactions_config = silver_config["tables"][0]

df_test = spark.table(tabla_transactions_config["source"])

print("Antes:")
print(df_test.columns[:10])

df_renamed = aplicar_renames(
    df_test,
    tabla_transactions_config["transformations"].get("renames", [])
)

print("\nDespués:")
print(df_renamed.columns[:10])

display(df_renamed.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 — Función: aplicar renames
# MAGIC
# MAGIC La función `aplicar_renames()` recibe un DataFrame y una lista de renombrados desde el YAML.
# MAGIC
# MAGIC Cada regla tiene la forma:
# MAGIC
# MAGIC - `from`: nombre original de la columna
# MAGIC - `to`: nuevo nombre de la columna
# MAGIC
# MAGIC Esto permite cambiar nombres de columnas sin modificar la lógica del notebook.

# COMMAND ----------

# =============================================================================
# Parte 3 — Función: aplicar casts con expresiones Spark SQL
# =============================================================================

from pyspark.sql.functions import expr

def aplicar_casts(df, casts: list):
    """
    Aplica casts definidos en el YAML.
    Cada regla tiene:
    - expression: expresión Spark SQL
    - type: tipo destino
    - alias: nombre de la columna resultante
    """
    for cast_rule in casts:
        expression = cast_rule["expression"]
        data_type = cast_rule["type"]
        alias = cast_rule["alias"]

        df = df.withColumn(alias, expr(expression).cast(data_type))
        print(f"Cast aplicado: {expression} AS {data_type} -> {alias}")

    return df


df_cast = aplicar_casts(
    df_renamed,
    tabla_transactions_config["transformations"].get("casts", [])
)

print("Schema después de casts:")
df_cast.printSchema()

display(
    df_cast.select(
        "transaction_id",
        "user_id",
        "amount",
        "transaction_date"
    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 4 — Función: columnas derivadas
# MAGIC
# MAGIC La función `aplicar_columnas_derivadas()` agrega columnas calculadas a partir de expresiones declaradas en el YAML.
# MAGIC
# MAGIC En esta actividad se generan columnas como hora, día de la semana, mes, año, fin de semana y valor absoluto del monto.

# COMMAND ----------

# =============================================================================
# Parte 4 — Función: columnas derivadas
# =============================================================================

def aplicar_columnas_derivadas(df, derived_columns: list):
    """
    Agrega columnas calculadas a partir de expresiones Spark SQL declaradas en YAML.
    """
    for derived_rule in derived_columns:
        nombre_columna = derived_rule["name"]
        expression = derived_rule["expression"]

        df = df.withColumn(nombre_columna, expr(expression))
        print(f"Columna derivada agregada: {nombre_columna} = {expression}")

    return df


df_derived = aplicar_columnas_derivadas(
    df_cast,
    tabla_transactions_config["transformations"].get("derived_columns", [])
)

display(
    df_derived.select(
        "transaction_id",
        "transaction_date",
        "hora",
        "dia_semana",
        "es_fin_de_semana",
        "mes",
        "anio",
        "amount",
        "amount_abs"
    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 5 — Función: drops y metadatos
# MAGIC
# MAGIC Después de crear las columnas necesarias, se eliminan columnas que ya no se requieren y se agregan metadatos de procesamiento Silver.
# MAGIC
# MAGIC Los metadatos permiten auditar cuándo se procesó la tabla y desde qué tabla Bronze provienen los datos.

# COMMAND ----------

# =============================================================================
# Parte 5 — Función: drops y metadatos
# =============================================================================

from pyspark.sql.functions import lit

def aplicar_drops(df, drops: list):
    """
    Elimina columnas declaradas en el YAML.
    Solo elimina columnas que existan en el DataFrame.
    """
    columnas_existentes = [columna for columna in drops if columna in df.columns]

    if columnas_existentes:
        df = df.drop(*columnas_existentes)
        print(f"Columnas eliminadas: {columnas_existentes}")
    else:
        print("No hay columnas para eliminar o las columnas declaradas no existen.")

    return df


def agregar_metadata(df, metadata_config: list):
    """
    Agrega columnas de auditoría Silver.
    Cada item puede tener:
    - column + expression
    - column + value
    """
    for metadata_rule in metadata_config:
        columna = metadata_rule["column"]

        if "expression" in metadata_rule:
            df = df.withColumn(columna, expr(metadata_rule["expression"]))
            print(f"Metadata agregada: {columna} = {metadata_rule['expression']}")

        elif "value" in metadata_rule:
            df = df.withColumn(columna, lit(metadata_rule["value"]))
            print(f"Metadata agregada: {columna} = {metadata_rule['value']}")

        else:
            print(f"Advertencia: metadata sin expression/value para columna {columna}")

    return df


df_drop = aplicar_drops(
    df_derived,
    tabla_transactions_config["transformations"].get("drops", [])
)

df_metadata = agregar_metadata(
    df_drop,
    tabla_transactions_config["transformations"].get("add_metadata", [])
)

print("Columnas finales después de drops y metadata:")
print(df_metadata.columns)

display(
    df_metadata.select(
        "transaction_id",
        "user_id",
        "amount",
        "transaction_date",
        "hora",
        "dia_semana",
        "es_fin_de_semana",
        "amount_abs",
        "_processed_at",
        "_source_table"
    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 6 — Pipeline completa de una tabla
# MAGIC
# MAGIC En esta sección se ensamblan todas las funciones anteriores en `transformar_tabla_silver()`.
# MAGIC
# MAGIC La función lee una tabla Bronze, aplica las transformaciones declaradas en el YAML, crea el schema destino si no existe y escribe la tabla Silver en formato Delta.

# COMMAND ----------

# =============================================================================
# Parte 6 — Pipeline completa de una tabla
# =============================================================================

def transformar_tabla_silver(tabla_config: dict) -> int:
    """
    Ejecuta la pipeline completa de transformación Silver para una tabla.

    Lee de Bronze, aplica transformaciones definidas en YAML,
    escribe en Silver y retorna el número de filas escritas.
    """
    nombre = tabla_config["name"]
    fuente = tabla_config["source"]
    destino = tabla_config["destination"]
    transformaciones = tabla_config["transformations"]
    write_mode = tabla_config.get("write_mode", "overwrite")

    print("=" * 80)
    print(f"Transformando tabla: {nombre}")
    print(f"Fuente Bronze:       {fuente}")
    print(f"Destino Silver:      {destino}")
    print(f"Modo escritura:      {write_mode}")

    # 1. Leer fuente Bronze
    df = spark.table(fuente)
    filas_origen = df.count()
    print(f"Filas leídas de {fuente}: {filas_origen:,}")

    # 2. Aplicar transformaciones en orden controlado
    df = aplicar_renames(df, transformaciones.get("renames", []))
    df = aplicar_casts(df, transformaciones.get("casts", []))
    df = aplicar_columnas_derivadas(df, transformaciones.get("derived_columns", []))
    df = aplicar_drops(df, transformaciones.get("drops", []))
    df = agregar_metadata(df, transformaciones.get("add_metadata", []))

    # 3. Crear schema destino
    schema_destino = destino.split(".")[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_destino}")

    # 4. Escribir tabla Delta
    (
        df.write
        .format("delta")
        .mode(write_mode)
        .saveAsTable(destino)
    )

    filas_destino = df.count()

    print(f"Tabla Silver escrita: {destino}")
    print(f"Filas escritas:       {filas_destino:,}")

    return filas_destino


tabla_transactions = silver_config["tables"][0]

n_transactions = transformar_tabla_silver(tabla_transactions)

print(f"\nTotal filas Silver transactions: {n_transactions:,}")

# COMMAND ----------

# =============================================================================
# Evidencia — Verificación de silver.transactions
# =============================================================================

df_silver_transactions = spark.table("silver.transactions")

print(f"Tabla validada: silver.transactions")
print(f"Filas en silver.transactions: {df_silver_transactions.count():,}")
print(f"Columnas en silver.transactions: {df_silver_transactions.columns}")

df_silver_transactions.printSchema()

display(
    df_silver_transactions.select(
        "transaction_id",
        "user_id",
        "amount",
        "transaction_date",
        "hora",
        "dia_semana",
        "es_fin_de_semana",
        "amount_abs",
        "_processed_at",
        "_source_table"
    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 7 — Loop sobre todas las tablas Silver
# MAGIC
# MAGIC En esta sección se ejecuta la función `transformar_tabla_silver()` para todas las tablas declaradas en el YAML.
# MAGIC
# MAGIC El loop incluye manejo de errores por tabla. Si una tabla falla, el error queda registrado en el resumen sin ocultar qué tabla falló.

# COMMAND ----------

# =============================================================================
# Parte 7 — Loop sobre todas las tablas Silver
# =============================================================================

from pyspark.sql.types import StructType, StructField, StringType, LongType

resultados_silver = []

for tabla_config in silver_config["tables"]:
    nombre_tabla = tabla_config["name"]

    try:
        filas = transformar_tabla_silver(tabla_config)

        resultados_silver.append({
            "tabla": nombre_tabla,
            "destino": tabla_config["destination"],
            "filas": int(filas),
            "estado": "OK",
            "error": ""
        })

    except Exception as error:
        resultados_silver.append({
            "tabla": nombre_tabla,
            "destino": tabla_config.get("destination", ""),
            "filas": 0,
            "estado": "ERROR",
            "error": str(error)[:500]
        })

        print(f"ERROR procesando {nombre_tabla}: {error}")

print("\n" + "=" * 80)
print("RESUMEN SILVER")
print("=" * 80)

for resultado in resultados_silver:
    print(
        f"{resultado['tabla']:20s} -> "
        f"{resultado['destino']:35s} | "
        f"{resultado['filas']:>12,} filas | "
        f"{resultado['estado']}"
    )

print("=" * 80)
print(f"Total tablas configuradas: {len(resultados_silver)}")
print(f"Tablas OK: {len([r for r in resultados_silver if r['estado'] == 'OK'])}")
print(f"Tablas con error: {len([r for r in resultados_silver if r['estado'] == 'ERROR'])}")

schema_resultados = StructType([
    StructField("tabla", StringType(), False),
    StructField("destino", StringType(), False),
    StructField("filas", LongType(), False),
    StructField("estado", StringType(), False),
    StructField("error", StringType(), False),
])

df_resultados_silver = spark.createDataFrame(resultados_silver, schema=schema_resultados)

display(df_resultados_silver)

# COMMAND ----------

# =============================================================================
# Evidencia — Tablas Silver creadas por el loop
# =============================================================================

display(spark.sql("SHOW TABLES IN silver"))

for tabla in ["silver.transactions", "silver.users"]:
    df_validacion = spark.table(tabla)
    print("=" * 80)
    print(f"Tabla: {tabla}")
    print(f"Filas: {df_validacion.count():,}")
    print(f"Columnas: {df_validacion.columns}")
    display(df_validacion.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 9 — Reflexión
# MAGIC
# MAGIC ### 1. ¿Qué ocurre si la tarea `silver_transform` falla y la vuelves a correr manualmente? ¿Bronze se vuelve a ejecutar?
# MAGIC
# MAGIC Si se vuelve a correr únicamente la task `silver_transform`, Bronze no necesariamente se vuelve a ejecutar. En Databricks Jobs se puede reparar o reintentar una task específica dependiendo de la ejecución.  
# MAGIC La dependencia `depends_on` garantiza el orden cuando corre el Job completo: primero Bronze y luego Silver. Si Bronze falla, Silver no se ejecuta. Si Silver falla, se puede revisar el error y volver a ejecutar la task de Silver sin repetir toda la ingesta Bronze, siempre que las tablas Bronze ya estén disponibles y consistentes.
# MAGIC
# MAGIC ### 2. ¿Qué pasaría si una expresión del YAML Silver tiene un error de sintaxis? ¿Cuándo lo detectarías?
# MAGIC
# MAGIC Si una expresión Spark SQL del YAML tiene un error de sintaxis, el error se detecta cuando el notebook intenta aplicarla con `expr()` y Spark analiza la expresión.  
# MAGIC Por ejemplo, si `hour(transaction_date)` estuviera mal escrito, la falla ocurriría durante la transformación de esa tabla. Por eso el loop tiene manejo de errores por tabla: permite registrar cuál tabla falló, cuál expresión estaba involucrada y continuar o detener según la criticidad del proceso.
# MAGIC
# MAGIC ### 3. ¿Importa el orden de transformaciones?
# MAGIC
# MAGIC Sí, el orden importa. En esta actividad se aplica el orden:
# MAGIC
# MAGIC `renames → casts → derived_columns → drops → metadata`
# MAGIC
# MAGIC Ese orden evita errores de dependencia. Por ejemplo, primero se crea `transaction_date` a partir de `date`, luego se calculan columnas derivadas como `hora`, `mes` y `anio`, y solo después se elimina `date`.  
# MAGIC Si se aplicaran los `drops` antes de las columnas derivadas, se podría eliminar una columna necesaria y la transformación fallaría.
# MAGIC
# MAGIC ### 4. ¿Qué ventajas tiene exportar el Job JSON al repositorio?
# MAGIC
# MAGIC Exportar el Job JSON permite versionar la definición del Job como código.  
# MAGIC Esto ayuda a saber qué tasks existen, qué notebooks ejecutan, qué parámetros usan y cómo están definidas las dependencias. También facilita recrear el Job en otro workspace, revisar cambios por Pull Request y mantener trazabilidad de la configuración operativa de la pipeline.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 10 — Carga incremental con MERGE INTO
# MAGIC
# MAGIC Hasta ahora la escritura se hizo con `overwrite`, lo cual reprocesa toda la tabla.
# MAGIC
# MAGIC En esta sección se prueba `MERGE INTO` de Delta Lake para simular una carga incremental tipo SCD1: si la llave ya existe, se actualiza el registro; si no existe, se inserta.
# MAGIC
# MAGIC Para mantener compatibilidad de columnas, el batch incremental se toma desde `silver.users`, que ya contiene la llave normalizada `user_id`.

# COMMAND ----------

# =============================================================================
# Parte 10 — MERGE INTO SCD1 para usuarios
# =============================================================================

from pyspark.sql.functions import current_timestamp

# Simular un batch incremental desde Silver para mantener columnas compatibles
df_usuarios_nuevos = (
    spark.table("silver.users")
    .limit(500)
)

df_usuarios_nuevos.createOrReplaceTempView("usuarios_source")

# Crear tabla destino incremental si no existe, con la misma estructura de silver.users
spark.sql("""
    CREATE TABLE IF NOT EXISTS silver.users_scd1
    USING DELTA
    AS SELECT * FROM silver.users WHERE 1 = 0
""")

filas_antes = spark.table("silver.users_scd1").count()

spark.sql("""
    MERGE INTO silver.users_scd1 AS destino
    USING usuarios_source AS fuente
    ON destino.user_id = fuente.user_id
    WHEN MATCHED THEN
        UPDATE SET *
    WHEN NOT MATCHED THEN
        INSERT *
""")

filas_despues = spark.table("silver.users_scd1").count()

print("MERGE SCD1 ejecutado sobre silver.users_scd1")
print(f"Filas antes del MERGE:   {filas_antes:,}")
print(f"Filas después del MERGE: {filas_despues:,}")
print(f"Filas batch incremental: {df_usuarios_nuevos.count():,}")

display(spark.table("silver.users_scd1").limit(10))

spark.sql("DESCRIBE HISTORY silver.users_scd1").select(
    "version",
    "timestamp",
    "operation",
    "operationMetrics"
).show(5, truncate=False)

# COMMAND ----------

# =============================================================================
# Reparación — asegurar tabla silver.transactions_incremental para evidencia final
# =============================================================================

# Verificar tablas incrementales existentes
print("Tablas relacionadas con incremental:")
display(spark.sql("SHOW TABLES IN silver LIKE '*incremental*'"))

# Simular batch de transacciones desde Silver
df_transacciones_nuevas = spark.table("silver.transactions").limit(1000)
df_transacciones_nuevas.createOrReplaceTempView("tx_source")

# Crear tabla destino incremental si no existe
spark.sql("""
    CREATE TABLE IF NOT EXISTS silver.transactions_incremental
    USING DELTA
    AS SELECT * FROM silver.transactions WHERE 1 = 0
""")

filas_tx_antes = spark.table("silver.transactions_incremental").count()

spark.sql("""
    MERGE INTO silver.transactions_incremental AS destino
    USING tx_source AS fuente
    ON destino.transaction_id = fuente.transaction_id
    WHEN MATCHED AND destino.amount != fuente.amount THEN
        UPDATE SET *
    WHEN NOT MATCHED THEN
        INSERT *
""")

filas_tx_despues = spark.table("silver.transactions_incremental").count()

print("MERGE incremental ejecutado sobre silver.transactions_incremental")
print(f"Filas antes del MERGE:   {filas_tx_antes:,}")
print(f"Filas después del MERGE: {filas_tx_despues:,}")
print(f"Filas batch incremental: {df_transacciones_nuevas.count():,}")

display(spark.table("silver.transactions_incremental").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Documentación MERGE — transacciones
# MAGIC
# MAGIC Para transacciones se creó la tabla `silver.transactions_incremental`.
# MAGIC
# MAGIC El `MERGE INTO` compara por `transaction_id`.  
# MAGIC Si la transacción ya existe y el valor de `amount` cambió, se actualiza.  
# MAGIC Si la transacción no existe, se inserta.
# MAGIC
# MAGIC En comparación con `overwrite`, `MERGE INTO` evita reescribir toda la tabla y permite procesar únicamente registros nuevos o modificados. Esto es más adecuado para cargas incrementales en producción.

# COMMAND ----------

# =============================================================================
# Evidencia final — Actividad 04 Silver metadata-driven
# =============================================================================

print("=" * 80)
print("EVIDENCIA FINAL — ACTIVIDAD 04")
print("=" * 80)

tablas_finales = [
    "silver.transactions",
    "silver.users",
    "silver.users_scd1",
    "silver.transactions_incremental"
]

for tabla in tablas_finales:
    try:
        df_tabla = spark.table(tabla)
        total_filas = df_tabla.count()
        print(f"OK    | {tabla:35s} | {total_filas:,} filas")
    except Exception as error:
        print(f"ERROR | {tabla:35s} | {str(error)[:200]}")

print("=" * 80)
print("Funciones implementadas:")
print("- aplicar_renames")
print("- aplicar_casts")
print("- aplicar_columnas_derivadas")
print("- aplicar_drops")
print("- agregar_metadata")
print("- transformar_tabla_silver")
print("=" * 80)
print("YAML usado: silver_config_daniel_guzman.yml")
print("Environment:", environment)

# COMMAND ----------

# =============================================================================
# Silver cards — normalización de tarjetas
# =============================================================================

try:
    environment_cards = dbutils.widgets.get("environment").strip().lower()
except Exception:
    environment_cards = "dev"

try:
    bronze_schema_cards = dbutils.widgets.get("bronze_schema").strip()
except Exception:
    bronze_schema_cards = "bronze_dev" if environment_cards == "dev" else "bronze"

try:
    silver_schema_cards = dbutils.widgets.get("silver_schema").strip()
except Exception:
    silver_schema_cards = "silver_dev" if environment_cards == "dev" else "silver"

source_cards = f"{bronze_schema_cards}.cards"
target_cards = f"{silver_schema_cards}.cards"

print("=" * 80)
print("SILVER CARDS — NORMALIZACIÓN")
print("=" * 80)
print(f"Environment   : {environment_cards}")
print(f"Source cards  : {source_cards}")
print(f"Target cards  : {target_cards}")
print("=" * 80)

if not spark.catalog.tableExists(source_cards):
    raise Exception(f"No existe la tabla fuente requerida: {source_cards}")

df_cards_bronze = spark.table(source_cards)

df_cards_silver = (
    df_cards_bronze
    .dropDuplicates()
)

# Limpieza básica de nombres de columnas por seguridad
for col_name in df_cards_silver.columns:
    clean_name = (
        col_name
        .strip()
        .lower()
        .replace(" ", "_")
        .replace("-", "_")
        .replace("/", "_")
    )

    if clean_name != col_name:
        df_cards_silver = df_cards_silver.withColumnRenamed(col_name, clean_name)

# Columnas técnicas de auditoría
from pyspark.sql import functions as F

df_cards_silver = (
    df_cards_silver
    .withColumn("_processed_at", F.current_timestamp())
    .withColumn("_environment", F.lit(environment_cards))
    .withColumn("_source_table", F.lit(source_cards))
)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {silver_schema_cards}")

(
    df_cards_silver
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_cards)
)

print("=" * 80)
print("SILVER CARDS COMPLETADO")
print("=" * 80)
print(f"Tabla destino : {target_cards}")
print(f"Filas         : {spark.table(target_cards).count():,}")
print("=" * 80)

display(spark.table(target_cards))

# COMMAND ----------

# =============================================================================
# Salida final Silver para pipeline_maestro
# =============================================================================

try:
    environment_final = dbutils.widgets.get("environment").lower()
except Exception:
    environment_final = "dev"

try:
    silver_schema_final = dbutils.widgets.get("silver_schema")
except Exception:
    silver_schema_final = "silver_dev" if environment_final == "dev" else "silver"

print("=" * 80)
print("SILVER COMPLETADO CORRECTAMENTE")
print("=" * 80)
print(f"Environment   : {environment_final}")
print(f"Silver schema : {silver_schema_final}")
print("=" * 80)

dbutils.notebook.exit(
    f"OK: Silver completado | environment={environment_final} | schema={silver_schema_final}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC