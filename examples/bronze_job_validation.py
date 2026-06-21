# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Job Validation — Actividad 04
# MAGIC
# MAGIC Este notebook se usa como task Bronze dentro del Databricks Job de la Actividad 04.
# MAGIC
# MAGIC La ingesta Bronze completa ya fue ejecutada previamente con el orquestador YAML de la Actividad 03.  
# MAGIC En este entorno Serverless/Free, ejecutar `dbutils.notebook.run()` dentro de un Job genera el error `REQUEST_LIMIT_EXCEEDED` porque solo se permite un run activo.
# MAGIC
# MAGIC Por eso, esta task valida que la capa Bronze requerida para Silver existe y está disponible antes de ejecutar la transformación Silver.
# MAGIC

# COMMAND ----------

# =============================================================================
# Bronze Job Validation — Actividad 04
# =============================================================================

dbutils.widgets.removeAll()

dbutils.widgets.dropdown(
    name="environment",
    defaultValue="dev",
    choices=["dev", "prod"],
    label="Entorno de ejecución"
)

environment = dbutils.widgets.get("environment")

tablas_bronze_requeridas = [
    "bronze.transactions",
    "bronze.users",
    "bronze.cards",
    "bronze.mcc_codes",
    "bronze.fraud_labels"
]

resultados_bronze = []

print("=" * 80)
print("VALIDACIÓN CAPA BRONZE PARA JOB")
print("=" * 80)
print(f"Environment: {environment}")

for tabla in tablas_bronze_requeridas:
    try:
        df = spark.table(tabla)
        total = df.count()

        resultados_bronze.append({
            "tabla": tabla,
            "filas": total,
            "estado": "OK",
            "error": ""
        })

        print(f"OK    | {tabla:30s} | {total:,} filas")

    except Exception as error:
        resultados_bronze.append({
            "tabla": tabla,
            "filas": 0,
            "estado": "ERROR",
            "error": str(error)[:300]
        })

        print(f"ERROR | {tabla:30s} | {str(error)[:300]}")

errores = [r for r in resultados_bronze if r["estado"] == "ERROR"]

print("=" * 80)
print(f"Tablas Bronze validadas: {len(resultados_bronze)}")
print(f"Tablas OK: {len(resultados_bronze) - len(errores)}")
print(f"Tablas con error: {len(errores)}")
print("=" * 80)

display(spark.createDataFrame(resultados_bronze))

if errores:
    raise Exception("La validación Bronze falló. Hay tablas requeridas que no existen o no se pueden leer.")

dbutils.notebook.exit(
    f"OK: capa Bronze validada | tablas={len(resultados_bronze)} | environment={environment}"
)

# COMMAND ----------

