# Databricks notebook source
# MAGIC %md
# MAGIC # Actividad 01 — Semana 04: dbutils.widgets
# MAGIC
# MAGIC ## Parte 1 — Los 4 tipos de widget
# MAGIC
# MAGIC En esta parte se implementan los cuatro tipos principales de widgets en Databricks:
# MAGIC
# MAGIC - text
# MAGIC - dropdown
# MAGIC - combobox
# MAGIC - multiselect
# MAGIC
# MAGIC El objetivo es parametrizar notebooks para evitar valores quemados y permitir que los parámetros lleguen desde la interfaz, un Job u otro notebook.

# COMMAND ----------

# Limpiar widgets anteriores antes de definir nuevos
dbutils.widgets.removeAll()

# COMMAND ----------

# 1. TEXT — valor libre de texto
dbutils.widgets.text(
    name="source_path",
    defaultValue="/Volumes/workspace/default/week_4/transactions_data.csv",
    label="Ruta del archivo fuente"
)

# 2. DROPDOWN — selección única de lista fija
dbutils.widgets.dropdown(
    name="format",
    defaultValue="csv",
    choices=["csv", "json", "parquet", "delta"],
    label="Formato del archivo"
)

# 3. COMBOBOX — selección de lista O valor libre
dbutils.widgets.combobox(
    name="schema_name",
    defaultValue="bronze",
    choices=["bronze", "silver", "gold"],
    label="Schema de destino"
)

# 4. MULTISELECT — selección múltiple
dbutils.widgets.multiselect(
    name="tablas_a_procesar",
    defaultValue="transactions",
    choices=["transactions", "users", "cards", "mcc_codes", "fraud_labels"],
    label="Tablas a procesar"
)

# COMMAND ----------

# Leer los valores seleccionados
source_path = dbutils.widgets.get("source_path")
file_format = dbutils.widgets.get("format")
schema_name = dbutils.widgets.get("schema_name")
tablas_raw = dbutils.widgets.get("tablas_a_procesar")

# multiselect devuelve un string separado por comas — hay que parsear
tablas_a_procesar = [
    tabla.strip()
    for tabla in tablas_raw.split(",")
    if tabla.strip()
]

print(f"source_path:        {source_path}")
print(f"format:             {file_format}")
print(f"schema_name:        {schema_name}")
print(f"tablas_raw:         {tablas_raw}")
print(f"tablas_a_procesar:  {tablas_a_procesar}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación Parte 1
# MAGIC
# MAGIC ### ¿Cuándo usarías dropdown vs combobox?
# MAGIC
# MAGIC Usaría `dropdown` cuando quiero controlar completamente los valores permitidos. Por ejemplo, para seleccionar el formato de archivo entre `csv`, `json`, `parquet` o `delta`. Esto reduce errores porque el usuario solo puede escoger opciones válidas.
# MAGIC
# MAGIC Usaría `combobox` cuando quiero sugerir valores frecuentes, pero permitir que el usuario escriba uno diferente. Por ejemplo, podría sugerir `bronze`, `silver` y `gold`, pero permitir que en un entorno compartido alguien escriba `bronze_dev` o `bronze_daniel_guzman`.
# MAGIC
# MAGIC ### ¿Qué devuelve multiselect cuando seleccionas más de un valor?
# MAGIC
# MAGIC `multiselect` devuelve un string con los valores separados por comas.
# MAGIC
# MAGIC Por ejemplo:
# MAGIC
# MAGIC ```text
# MAGIC transactions,users,cards
# MAGIC ```
# MAGIC
# MAGIC Para procesarlo en Python, se usa `split(",")` y luego se limpian espacios con `strip()`:
# MAGIC
# MAGIC ```python
# MAGIC tablas_a_procesar = [
# MAGIC     t.strip()
# MAGIC     for t in tablas_raw.split(",")
# MAGIC ]
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 — Parámetros con valores por defecto útiles
# MAGIC
# MAGIC En esta parte se implementa un patrón de parametrización para controlar el entorno de ejecución.
# MAGIC
# MAGIC El usuario solo selecciona `dev` o `prod`, y el código traduce ese valor a un schema real usando `schema_map`.
# MAGIC
# MAGIC Esto evita exponer directamente nombres de schemas productivos en los widgets y reduce el riesgo de escribir en el entorno equivocado.

# COMMAND ----------

# Limpiar widgets anteriores antes de definir los nuevos de la Parte 2
dbutils.widgets.removeAll()

# Widget de entorno — controla a qué schema va la pipeline
dbutils.widgets.dropdown(
    name="environment",
    defaultValue="dev",
    choices=["dev", "prod"],
    label="Entorno"
)

# Widget de tabla destino — con nombre sugerido
dbutils.widgets.text(
    name="table_name",
    defaultValue="transactions",
    label="Nombre de tabla destino"
)

# Widget de modo de escritura
dbutils.widgets.dropdown(
    name="write_mode",
    defaultValue="overwrite",
    choices=["overwrite", "append", "merge"],
    label="Modo de escritura"
)

# COMMAND ----------

# Leer valores seleccionados
environment = dbutils.widgets.get("environment")
table_name = dbutils.widgets.get("table_name")
write_mode = dbutils.widgets.get("write_mode")

# El schema cambia según el entorno
schema_map = {
    "dev": "bronze_dev",
    "prod": "bronze"
}

target_schema = schema_map[environment]
full_table_name = f"{target_schema}.{table_name}"

print(f"Entorno:      {environment}")
print(f"Tabla final:  {full_table_name}")
print(f"Modo:         {write_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Documentación Parte 2
# MAGIC
# MAGIC El patrón clave de esta parte es que el widget recibe un valor simple como `dev` o `prod`, y el código lo transforma internamente en un schema real mediante `schema_map`.
# MAGIC
# MAGIC Esto evita que el usuario escriba directamente nombres de schemas productivos en la interfaz. En un pipeline real, este parámetro podría llegar desde un Job de Databricks sin modificar el código del notebook.
# MAGIC
# MAGIC También permite que el mismo notebook funcione en distintos entornos sin cambiar rutas, tablas o nombres quemados dentro del código.
