# Databricks notebook source
# =============================================================================
# Proyecto Semana 04 — Gold Notebook
# =============================================================================
# Propósito:
#   Generar una tabla Gold de reporte diario de fraude a partir de Silver.
#
# Fuente:
#   silver_dev.transactions  o  silver.transactions según environment
#
# Destino:
#   gold_dev.reporte_fraude_diario  o  gold.reporte_fraude_diario
# =============================================================================

from pyspark.sql import functions as F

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

default_silver_schema = "silver_dev" if environment == "dev" else "silver"
default_gold_schema = "gold_dev" if environment == "dev" else "gold"

silver_schema = get_widget_or_default_safe("silver_schema", default_silver_schema)
gold_schema = get_widget_or_default_safe("gold_schema", default_gold_schema)

silver_table = f"{silver_schema}.transactions"
gold_table = f"{gold_schema}.reporte_fraude_diario"

print("=" * 80)
print("GOLD NOTEBOOK — REPORTE DE FRAUDE DIARIO")
print("=" * 80)
print(f"Environment   : {environment}")
print(f"Silver schema : {silver_schema}")
print(f"Gold schema   : {gold_schema}")
print(f"Fuente        : {silver_table}")
print(f"Destino       : {gold_table}")
print("=" * 80)

# COMMAND ----------

# =============================================================================
# Parte 1 — Validar fuente Silver
# =============================================================================

if not spark.catalog.tableExists(silver_table):
    raise Exception(f"No existe la tabla Silver requerida: {silver_table}")

df_silver = spark.table(silver_table)

print("=" * 80)
print("VALIDACIÓN FUENTE SILVER")
print("=" * 80)
print(f"Tabla fuente : {silver_table}")
print(f"Filas        : {df_silver.count():,}")
print("Columnas:")
print(df_silver.columns)
print("=" * 80)

display(df_silver)

# COMMAND ----------

# =============================================================================
# Parte 2 — Preparar columnas para Gold
# =============================================================================

from pyspark.sql.types import MapType, StringType

columnas = df_silver.columns

print("=" * 80)
print("COLUMNAS SILVER TRANSACTIONS")
print("=" * 80)
print(columnas)
print("=" * 80)

# -----------------------------------------------------------------------------
# Fecha de transacción
# -----------------------------------------------------------------------------
if "transaction_date" in columnas:
    df_base = df_silver.withColumn("fecha", F.to_date(F.col("transaction_date")))
elif "date" in columnas:
    df_base = df_silver.withColumn("fecha", F.to_date(F.col("date")))
else:
    raise Exception(
        "No se encontró columna de fecha válida. Se esperaba transaction_date o date."
    )

# -----------------------------------------------------------------------------
# Monto
# -----------------------------------------------------------------------------
if "amount" not in columnas:
    raise Exception("No se encontró la columna amount en Silver.")

df_base = df_base.withColumn("amount", F.col("amount").cast("double"))

# -----------------------------------------------------------------------------
# Identificador de transacción
# -----------------------------------------------------------------------------
id_col_transactions = None

for candidato in ["transaction_id", "id", "tx_id"]:
    if candidato in df_base.columns:
        id_col_transactions = candidato
        break

if id_col_transactions is None:
    raise Exception(
        "No se encontró identificador de transacción. "
        "Se esperaba transaction_id, id o tx_id."
    )

df_base = df_base.withColumn(
    "transaction_id_gold",
    F.col(id_col_transactions).cast("string")
)

# -----------------------------------------------------------------------------
# Indicador de fraude
# -----------------------------------------------------------------------------
if "is_fraud" in df_base.columns:
    df_base = df_base.withColumn(
        "is_fraud_int",
        F.when(
            F.lower(F.trim(F.col("is_fraud").cast("string"))).isin(
                "1", "1.0", "true", "yes", "y", "si", "sí", "fraud", "fraudulent"
            ),
            F.lit(1)
        ).otherwise(F.lit(0))
    )

elif "fraud" in df_base.columns:
    df_base = df_base.withColumn(
        "is_fraud_int",
        F.when(
            F.lower(F.trim(F.col("fraud").cast("string"))).isin(
                "1", "1.0", "true", "yes", "y", "si", "sí", "fraud", "fraudulent"
            ),
            F.lit(1)
        ).otherwise(F.lit(0))
    )

else:
    print("=" * 80)
    print("Silver no trae columna de fraude. Se intenta enriquecer desde Bronze fraud_labels.")
    print("=" * 80)

    bronze_schema = "bronze_dev" if environment == "dev" else "bronze"
    fraud_labels_table = f"{bronze_schema}.fraud_labels"

    if not spark.catalog.tableExists(fraud_labels_table):
        raise Exception(
            f"No existe {fraud_labels_table} y Silver tampoco trae columna de fraude."
        )

    df_labels = spark.table(fraud_labels_table)

    print("Columnas fraud_labels:")
    print(df_labels.columns)
    print("Tipos fraud_labels:")
    print(df_labels.dtypes)

    label_columns = df_labels.columns
    label_types = dict(df_labels.dtypes)

    # Caso 1: fraud_labels viene normalizado con id / target
    if "id" in label_columns and "target" in label_columns:
        df_labels_clean = (
            df_labels
            .select(
                F.col("id").cast("string").alias("transaction_id_gold"),
                F.col("target").cast("string").alias("fraud_raw")
            )
        )

    # Caso 2: fraud_labels viene como transaction_id / target
    elif "transaction_id" in label_columns and "target" in label_columns:
        df_labels_clean = (
            df_labels
            .select(
                F.col("transaction_id").cast("string").alias("transaction_id_gold"),
                F.col("target").cast("string").alias("fraud_raw")
            )
        )

    # Caso 3: fraud_labels viene como json_key / json_value
    elif "json_key" in label_columns and "json_value" in label_columns:
        json_value_type = label_types.get("json_value", "")

        print("=" * 80)
        print("Detectado formato json_key/json_value en fraud_labels.")
        print(f"Tipo json_value: {json_value_type}")
        print("=" * 80)

        keys_muestra = [
            r["json_key"]
            for r in df_labels.select("json_key").distinct().limit(20).collect()
        ]

        print("Muestra json_key:")
        print(keys_muestra)

        # Caso 3A: json_key = target y json_value es map<id, label>
        if json_value_type.startswith("map"):
            df_labels_clean = (
                df_labels
                .filter(F.col("json_key") == "target")
                .select(
                    F.explode(F.col("json_value")).alias(
                        "transaction_id_gold",
                        "fraud_raw"
                    )
                )
            )

        # Caso 3B: json_key = target y json_value es string JSON con mapa
        elif "target" in keys_muestra:
            df_labels_clean = (
                df_labels
                .filter(F.col("json_key") == "target")
                .select(
                    F.explode(
                        F.from_json(
                            F.col("json_value").cast("string"),
                            MapType(StringType(), StringType())
                        )
                    ).alias("transaction_id_gold", "fraud_raw")
                )
            )

        # Caso 3C: json_key ya es id y json_value ya es label
        else:
            df_labels_clean = (
                df_labels
                .select(
                    F.col("json_key").cast("string").alias("transaction_id_gold"),
                    F.col("json_value").cast("string").alias("fraud_raw")
                )
            )

    else:
        raise Exception(
            "No se encontraron columnas compatibles en fraud_labels. "
            f"Columnas disponibles: {label_columns}"
        )

    df_labels_clean = (
        df_labels_clean
        .filter(F.col("transaction_id_gold").isNotNull())
        .filter(F.col("fraud_raw").isNotNull())
        .withColumn(
            "is_fraud_int",
            F.when(
                F.lower(F.trim(F.col("fraud_raw").cast("string"))).isin(
                    "1", "1.0", "true", "yes", "y", "si", "sí", "fraud", "fraudulent"
                ),
                F.lit(1)
            ).otherwise(F.lit(0))
        )
        .select("transaction_id_gold", "is_fraud_int")
        .dropDuplicates(["transaction_id_gold"])
    )

    print("=" * 80)
    print("LABELS DE FRAUDE PREPARADOS")
    print("=" * 80)
    print(f"Filas labels: {df_labels_clean.count():,}")
    print("=" * 80)

    display(df_labels_clean)

    df_base = (
        df_base
        .join(df_labels_clean, on="transaction_id_gold", how="left")
        .withColumn("is_fraud_int", F.coalesce(F.col("is_fraud_int"), F.lit(0)))
    )

df_base = df_base.filter(F.col("fecha").isNotNull())

print("=" * 80)
print("BASE GOLD PREPARADA")
print("=" * 80)
print(f"Filas válidas para Gold: {df_base.count():,}")
print("=" * 80)

display(df_base)

# COMMAND ----------

# =============================================================================
# Parte 3 — Crear reporte diario de fraude
# =============================================================================

df_gold = (
    df_base
    .groupBy("fecha")
    .agg(
        F.count("*").alias("total_transacciones"),
        F.sum(F.col("is_fraud_int")).alias("transacciones_fraude"),
        F.sum(F.when(F.col("is_fraud_int") == 0, F.lit(1)).otherwise(F.lit(0))).alias("transacciones_no_fraude"),
        F.round(F.sum("amount"), 2).alias("monto_total"),
        F.round(F.sum(F.when(F.col("is_fraud_int") == 1, F.col("amount")).otherwise(F.lit(0.0))), 2).alias("monto_fraude"),
        F.round(F.sum(F.when(F.col("is_fraud_int") == 0, F.col("amount")).otherwise(F.lit(0.0))), 2).alias("monto_no_fraude"),
        F.round(F.avg("amount"), 2).alias("monto_promedio"),
        F.round(F.avg(F.when(F.col("is_fraud_int") == 1, F.col("amount"))), 2).alias("monto_promedio_fraude")
    )
    .withColumn(
        "tasa_fraude",
        F.round(F.col("transacciones_fraude") / F.col("total_transacciones"), 6)
    )
    .withColumn("_processed_at", F.current_timestamp())
    .withColumn("_source_table", F.lit(silver_table))
    .orderBy("fecha")
)

print("=" * 80)
print("REPORTE GOLD GENERADO")
print("=" * 80)
print(f"Filas Gold: {df_gold.count():,}")
print("=" * 80)

display(df_gold)

# COMMAND ----------

# =============================================================================
# Parte 4 — Escribir tabla Gold
# =============================================================================

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {gold_schema}")

(
    df_gold.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(gold_table)
)

print("=" * 80)
print("TABLA GOLD ESCRITA CORRECTAMENTE")
print("=" * 80)
print(f"Tabla destino : {gold_table}")
print(f"Filas         : {spark.table(gold_table).count():,}")
print("=" * 80)

display(spark.table(gold_table))

# COMMAND ----------

# =============================================================================
# Parte 5 — Salida final Gold para pipeline_maestro
# =============================================================================

print("=" * 80)
print("GOLD COMPLETADO CORRECTAMENTE")
print("=" * 80)
print(f"Environment : {environment}")
print(f"Gold schema : {gold_schema}")
print(f"Tabla Gold  : {gold_table}")
print("=" * 80)

dbutils.notebook.exit(
    f"OK: Gold completado | environment={environment} | schema={gold_schema} | table={gold_table}"
)