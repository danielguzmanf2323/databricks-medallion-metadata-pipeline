# Databricks notebook source
# MAGIC %md
# MAGIC # Parte 4 — Orquestador con dbutils.notebook.run()
# MAGIC
# MAGIC Este notebook ejecuta el notebook genérico `bronze_generico_daniel_guzman` desde otro notebook y le pasa parámetros dinámicos.
# MAGIC
# MAGIC La lógica simula una orquestación manual usando `dbutils.notebook.run()`.
# MAGIC
# MAGIC Se procesan cuatro fuentes:
# MAGIC
# MAGIC - transactions
# MAGIC - users
# MAGIC - cards
# MAGIC - mcc_codes
# MAGIC
# MAGIC El objetivo es demostrar que el notebook Bronze genérico puede reutilizarse para diferentes archivos y tablas sin modificar su código.

# COMMAND ----------

# Obtener la ruta actual del notebook orquestador
current_notebook_path = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

# Calcular la carpeta actual para llamar al notebook hermano
base_path = "/".join(current_notebook_path.split("/")[:-1])

# Notebook genérico a ejecutar
NOTEBOOK_PATH = f"{base_path}/bronze_generico_daniel_guzman"

print(f"Notebook actual:   {current_notebook_path}")
print(f"Carpeta base:      {base_path}")
print(f"Notebook llamado:  {NOTEBOOK_PATH}")

# Lista de fuentes a procesar
fuentes = [
    {
        "source_path": "/Volumes/workspace/default/week_2_daniel/transactions_data.csv",
        "format": "csv",
        "schema_name": "bronze_dev",
        "table_name": "transactions_orq_daniel_guzman",
        "write_mode": "overwrite"
    },
    {
        "source_path": "/Volumes/workspace/default/week_2_daniel/users_data.csv",
        "format": "csv",
        "schema_name": "bronze_dev",
        "table_name": "users_orq_daniel_guzman",
        "write_mode": "overwrite"
    },
    {
        "source_path": "/Volumes/workspace/default/week_2_daniel/cards_data.csv",
        "format": "csv",
        "schema_name": "bronze_dev",
        "table_name": "cards_orq_daniel_guzman",
        "write_mode": "overwrite"
    },
    {
        "source_path": "/Volumes/workspace/default/week_2_daniel/mcc_codes.json",
        "format": "json",
        "schema_name": "bronze_dev",
        "table_name": "mcc_codes_orq_daniel_guzman",
        "write_mode": "overwrite"
    }
]

# COMMAND ----------

resultados = []

for fuente in fuentes:
    tabla = fuente["table_name"]

    print(f"Procesando: {tabla}...")

    try:
        resultado = dbutils.notebook.run(
            path=NOTEBOOK_PATH,
            timeout_seconds=900,
            arguments=fuente
        )

        resultados.append({
            "tabla": tabla,
            "estado": "OK",
            "resultado": resultado
        })

        print(f"  → {resultado}")

    except Exception as error:
        resultados.append({
            "tabla": tabla,
            "estado": "ERROR",
            "resultado": str(error)
        })

        print(f"  → ERROR: {error}")

print("\nResumen de ejecución:")
for r in resultados:
    print(f"  {r['tabla']} | {r['estado']} | {r['resultado']}")

# COMMAND ----------

from pyspark.sql import Row

df_resultados = spark.createDataFrame([Row(**r) for r in resultados])

display(df_resultados)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación Parte 4
# MAGIC
# MAGIC ### ¿Qué pasa si uno de los notebooks falla?
# MAGIC
# MAGIC Si uno de los notebooks llamados falla, `dbutils.notebook.run()` lanza una excepción y la ejecución del orquestador podría detenerse si no se controla el error.
# MAGIC
# MAGIC En este notebook se usa `try/except` para capturar el error por cada fuente. Así, si una tabla falla, el orquestador registra el error y puede continuar con las siguientes fuentes.
# MAGIC
# MAGIC ### ¿Cómo capturarías ese error?
# MAGIC
# MAGIC El error se captura envolviendo la llamada a `dbutils.notebook.run()` en un bloque `try/except`.
# MAGIC
# MAGIC Cuando la ejecución es correcta, se guarda el resultado devuelto por `dbutils.notebook.exit()`.
# MAGIC
# MAGIC Cuando falla, se guarda el mensaje de error en la lista `resultados`, junto con el nombre de la tabla y el estado `ERROR`.
# MAGIC
# MAGIC Este patrón permite construir un resumen final de ejecución para saber qué fuentes se procesaron correctamente y cuáles fallaron.
