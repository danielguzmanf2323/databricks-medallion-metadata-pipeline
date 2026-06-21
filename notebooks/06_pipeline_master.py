# Databricks notebook source
# MAGIC %md
# MAGIC # Proyecto Semana 04 — Pipeline end-to-end metadata-driven
# MAGIC
# MAGIC **Semana:** 04  
# MAGIC **Estudiante:** Daniel Guzmán  
# MAGIC **Tema:** YAML maestro, entornos dev/prod y pipeline Bronze → Silver → Gold  
# MAGIC
# MAGIC ## Objetivo
# MAGIC
# MAGIC Este notebook representa el pipeline maestro del proyecto de Semana 04.
# MAGIC
# MAGIC El objetivo es integrar las piezas construidas durante la semana:
# MAGIC
# MAGIC - Bronze metadata-driven desde YAML.
# MAGIC - Silver metadata-driven desde YAML.
# MAGIC - Gold analítico para reporte diario de fraude.
# MAGIC - Soporte de entornos `dev` y `prod`.
# MAGIC - Orquestación mediante parámetros de entorno.
# MAGIC
# MAGIC El widget `environment` controla el entorno completo del pipeline.

# COMMAND ----------

# =============================================================================
# Parte 1 — Widget maestro de entorno
# =============================================================================

dbutils.widgets.removeAll()

dbutils.widgets.dropdown(
    name="environment",
    defaultValue="dev",
    choices=["dev", "prod"],
    label="Entorno de ejecución"
)

environment = dbutils.widgets.get("environment").strip().lower()

if environment not in ["dev", "prod"]:
    raise ValueError(
        f"Entorno inválido: {environment}. "
        "Valores permitidos: dev, prod."
    )

catalog_name = "workspace"

# Mapa maestro de schemas por entorno y capa.
# Este mapa vive únicamente en el pipeline maestro.
SCHEMAS = {
    "dev": {
        "bronze": "bronze_dev",
        "silver": "silver_dev",
        "gold": "gold_dev",
    },
    "prod": {
        "bronze": "bronze",
        "silver": "silver",
        "gold": "gold",
    }
}

schemas = SCHEMAS[environment]

print("=" * 80)
print("PROYECTO SEMANA 04 — PIPELINE MAESTRO")
print("=" * 80)
print(f"Catálogo activo : {catalog_name}")
print(f"Entorno activo  : {environment}")
print(f"Bronze schema   : {schemas['bronze']}")
print(f"Silver schema   : {schemas['silver']}")
print(f"Gold schema     : {schemas['gold']}")
print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 — Resolución dinámica de rutas
# MAGIC
# MAGIC El pipeline maestro debe reutilizar notebooks de actividades anteriores sin copiar su lógica.
# MAGIC
# MAGIC Para evitar rutas quemadas, se toma la ruta del notebook actual y se calcula dinámicamente:
# MAGIC
# MAGIC - la raíz del repositorio;
# MAGIC - la carpeta del proyecto;
# MAGIC - la carpeta del estudiante;
# MAGIC - el orquestador Bronze de la Actividad 03;
# MAGIC - el notebook Silver metadata-driven de la Actividad 04;
# MAGIC - el notebook Gold del proyecto.
# MAGIC
# MAGIC Esto permite mover el proyecto dentro del repositorio sin tener que reescribir rutas manualmente.

# COMMAND ----------

# =============================================================================
# Parte 2 — Resolución dinámica de rutas
# =============================================================================

import os

notebook_path = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

repo_root = notebook_path.split("/semana_04/")[0]

PROJECT_DIR = f"{repo_root}/semana_04/proyecto/daniel_guzman"

# Notebooks: para dbutils.notebook.run se usan rutas SIN /Workspace
BRONZE_ORCHESTRATOR = (
    f"{repo_root}/"
    "semana_04/actividades/actividad_03/daniel_guzman/orquestador_yaml_bronze"
)

SILVER_NOTEBOOK = (
    f"{repo_root}/"
    "semana_04/actividades/actividad_04/daniel_guzman/silver_metadata_driven"
)

GOLD_NOTEBOOK = (
    f"{PROJECT_DIR}/gold_notebook"
)

# Configs: para leer archivos YAML se usan rutas CON /Workspace
BRONZE_CONFIG_PATH = (
    f"/Workspace{repo_root}/"
    "semana_04/configs/bronze_config.yml"
)

GOLD_CONFIG_PATH = (
    f"/Workspace{PROJECT_DIR}/configs/gold_config.yml"
)

print("=" * 80)
print("RESOLUCIÓN DINÁMICA DE RUTAS")
print("=" * 80)
print(f"Notebook actual      : {notebook_path}")
print(f"Repo root            : {repo_root}")
print(f"Project dir          : {PROJECT_DIR}")
print("-" * 80)
print(f"Bronze orchestrator  : {BRONZE_ORCHESTRATOR}")
print(f"Silver notebook      : {SILVER_NOTEBOOK}")
print(f"Gold notebook        : {GOLD_NOTEBOOK}")
print("-" * 80)
print(f"Bronze config        : {BRONZE_CONFIG_PATH}")
print(f"Gold config          : {GOLD_CONFIG_PATH}")
print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 — Validación de schemas por entorno
# MAGIC
# MAGIC Antes de ejecutar el pipeline se validan los schemas requeridos para el entorno seleccionado.
# MAGIC
# MAGIC Si algún schema no existe, se crea con `CREATE SCHEMA IF NOT EXISTS`. Esta operación es segura porque no elimina ni reemplaza objetos existentes.

# COMMAND ----------

# =============================================================================
# Parte 3 — Validar schemas requeridos
# =============================================================================

required_schemas = [
    schemas["bronze"],
    schemas["silver"],
    schemas["gold"],
]

existing_schemas = [
    row.databaseName
    for row in spark.sql(f"SHOW SCHEMAS IN {catalog_name}").collect()
]

print("=" * 80)
print("VALIDACIÓN DE SCHEMAS")
print("=" * 80)

for schema_name in required_schemas:
    full_schema_name = f"{catalog_name}.{schema_name}"

    if schema_name in existing_schemas:
        print(f"OK   Existe: {full_schema_name}")
    else:
        print(f"INFO No existe: {full_schema_name}. Se creará.")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {full_schema_name}")
        print(f"OK   Creado/validado: {full_schema_name}")

print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 4 — Validación de notebooks reutilizados
# MAGIC
# MAGIC El proyecto integra notebooks construidos en actividades anteriores.
# MAGIC
# MAGIC En esta parte se validan las rutas que el pipeline maestro usará para invocar:
# MAGIC
# MAGIC - el orquestador Bronze YAML de la Actividad 03;
# MAGIC - el notebook Silver metadata-driven de la Actividad 04;
# MAGIC - el notebook Gold del proyecto.
# MAGIC
# MAGIC Esta validación ayuda a detectar errores de nombres o rutas antes de ejecutar el pipeline completo.

# COMMAND ----------

# =============================================================================
# Parte 4 — Validar notebooks reutilizados
# =============================================================================

paths_to_validate = {
    "Bronze orchestrator": BRONZE_ORCHESTRATOR,
    "Silver notebook": SILVER_NOTEBOOK,
    "Gold notebook": GOLD_NOTEBOOK,
}

print("=" * 80)
print("VALIDACIÓN DE NOTEBOOKS REUTILIZADOS")
print("=" * 80)

for name, path in paths_to_validate.items():
    print(f"{name:22s}: {path}")

print("=" * 80)
print("Validación visual completada.")
print("Si las rutas impresas coinciden con los notebooks del repo, se puede continuar.")
print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 5 — Validación de archivos de configuración
# MAGIC
# MAGIC El enunciado indica que los configs de Bronze y Silver ya existen en `semana_04/configs/` y deben reutilizarse directamente.
# MAGIC
# MAGIC Esta celda lista los archivos disponibles en la carpeta de configuración para confirmar qué insumos existen antes de ejecutar el pipeline.

# COMMAND ----------

# =============================================================================
# Parte 5 — Validar archivos de configuración oficiales
# =============================================================================

import os

# Validar o reconstruir CONFIGS_DIR si no existe en memoria
if "CONFIGS_DIR" not in globals():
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
            "No fue posible resolver la raíz del repositorio. "
            "El notebook debe estar ubicado dentro de semana_04."
        )

    repo_root = notebook_path.split(marker)[0]
    CONFIGS_DIR = f"/Workspace{repo_root}/semana_04/configs"

print("=" * 80)
print("VALIDACIÓN DE CONFIGS OFICIALES")
print("=" * 80)
print(f"Directorio esperado: {CONFIGS_DIR}")
print("=" * 80)

try:
    archivos_config = os.listdir(CONFIGS_DIR)

    if len(archivos_config) == 0:
        print("WARN No se encontraron archivos en la carpeta de configs.")
    else:
        print("Archivos encontrados:")
        for archivo in archivos_config:
            print(f"- {archivo}")

except Exception as error:
    print("WARN No fue posible listar la carpeta de configs oficiales.")
    print(f"Detalle: {error}")

print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 5.1 — Validación del contenido de los configs oficiales
# MAGIC
# MAGIC Antes de ejecutar Bronze y Silver, se valida que los archivos YAML oficiales contienen configuración legible.
# MAGIC
# MAGIC Esta validación no modifica tablas ni ejecuta notebooks.  
# MAGIC Solo confirma que los archivos `bronze_config.yml` y `silver_config.yml` existen, se pueden leer y contienen la estructura esperada.

# COMMAND ----------

# =============================================================================
# Parte 5.1 — Validar contenido de configs oficiales
# =============================================================================

import yaml
from pyspark.sql.types import StructType, StructField, StringType

BRONZE_CONFIG_PATH = f"{CONFIGS_DIR}/bronze_config.yml"
SILVER_CONFIG_PATH = f"{CONFIGS_DIR}/silver_config.yml"

print("=" * 80)
print("LECTURA DE CONFIGS OFICIALES")
print("=" * 80)
print(f"Bronze config: {BRONZE_CONFIG_PATH}")
print(f"Silver config: {SILVER_CONFIG_PATH}")
print("=" * 80)

with open(BRONZE_CONFIG_PATH, "r", encoding="utf-8") as file:
    bronze_config = yaml.safe_load(file)

with open(SILVER_CONFIG_PATH, "r", encoding="utf-8") as file:
    silver_config = yaml.safe_load(file)

print("Configs cargados correctamente.")
print("=" * 80)

bronze_sources = bronze_config.get("sources", [])
silver_tables = silver_config.get("tables", [])

print(f"Fuentes Bronze declaradas: {len(bronze_sources)}")
print(f"Tablas Silver declaradas : {len(silver_tables)}")
print("=" * 80)


def safe_text(value):
    """
    Convierte valores nulos o estructuras simples a string para evitar errores
    de inferencia de tipos al crear DataFrames de validación.
    """
    if value is None:
        return ""
    return str(value)


bronze_schema_validation = StructType([
    StructField("layer", StringType(), True),
    StructField("name", StringType(), True),
    StructField("format", StringType(), True),
    StructField("source_path", StringType(), True),
    StructField("destination_schema", StringType(), True),
    StructField("destination_table", StringType(), True),
    StructField("write_mode", StringType(), True),
])

silver_schema_validation = StructType([
    StructField("layer", StringType(), True),
    StructField("name", StringType(), True),
    StructField("source", StringType(), True),
    StructField("destination", StringType(), True),
    StructField("write_mode", StringType(), True),
])


bronze_rows = []

for source in bronze_sources:
    destination = source.get("destination", {})

    bronze_rows.append({
        "layer": "bronze",
        "name": safe_text(source.get("name")),
        "format": safe_text(source.get("format")),
        "source_path": safe_text(source.get("source_path")),
        "destination_schema": safe_text(destination.get("schema")),
        "destination_table": safe_text(destination.get("table")),
        "write_mode": safe_text(destination.get("write_mode")),
    })


silver_rows = []

for table in silver_tables:
    silver_rows.append({
        "layer": "silver",
        "name": safe_text(table.get("name")),
        "source": safe_text(table.get("source")),
        "destination": safe_text(table.get("destination")),
        "write_mode": safe_text(table.get("write_mode")),
    })


print("Resumen Bronze config:")
if bronze_rows:
    df_bronze_config = spark.createDataFrame(
        bronze_rows,
        schema=bronze_schema_validation
    )
    display(df_bronze_config)
else:
    print("WARN No se encontraron fuentes en bronze_config.yml")


print("Resumen Silver config:")
if silver_rows:
    df_silver_config = spark.createDataFrame(
        silver_rows,
        schema=silver_schema_validation
    )
    display(df_silver_config)
else:
    print("WARN No se encontraron tablas en silver_config.yml")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 6 — Paso 1/3: Bronze vía orquestador YAML
# MAGIC
# MAGIC En este paso se reutiliza el orquestador Bronze construido en la Actividad 03.
# MAGIC
# MAGIC El pipeline maestro no contiene lógica de lectura de archivos ni define las fuentes manualmente.  
# MAGIC La definición de fuentes se mantiene en el archivo `semana_04/configs/bronze_config.yml`.
# MAGIC
# MAGIC El notebook maestro únicamente invoca el orquestador y le envía los parámetros del entorno activo.

# COMMAND ----------

# =============================================================================
# Parte 2 — Paso 1: Bronze vía orquestador YAML
# =============================================================================

import os

notebook_path = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

repo_root = notebook_path.split("/semana_04/")[0]

# Reutilizar el orquestador de Actividad 03
# Para dbutils.notebook.run se usa ruta de notebook SIN /Workspace
BRONZE_ORCHESTRATOR = (
    f"{repo_root}/"
    "semana_04/actividades/actividad_03/daniel_guzman/orquestador_yaml_bronze"
)

print("=" * 80)
print(f"PASO 1/3 — EJECUTANDO BRONZE EN ENTORNO: {environment}")
print("=" * 80)
print(f"Schema Bronze esperado : {schemas['bronze']}")
print(f"Notebook Bronze        : {BRONZE_ORCHESTRATOR}")
print("=" * 80)

resultado_bronze = dbutils.notebook.run(
    path=BRONZE_ORCHESTRATOR,
    timeout_seconds=1800,
    arguments={
        "environment": environment
    }
)

print("=" * 80)
print(f"Bronze completado: {resultado_bronze}")
print("=" * 80)

# COMMAND ----------

# =============================================================================
# Parte 3 — Paso 2/3: Ejecutar Silver desde el pipeline maestro
# =============================================================================

import os

try:
    environment
except NameError:
    try:
        environment = dbutils.widgets.get("environment")
    except Exception:
        dbutils.widgets.dropdown(
            "environment",
            "dev",
            ["dev", "prod"],
            "Entorno de ejecución"
        )
        environment = dbutils.widgets.get("environment")

environment = environment.lower()

SCHEMAS = {
    "dev": {
        "bronze": "bronze_dev",
        "silver": "silver_dev",
        "gold": "gold_dev",
    },
    "prod": {
        "bronze": "bronze",
        "silver": "silver",
        "gold": "gold",
    }
}

schemas = SCHEMAS[environment]

notebook_path = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

repo_root = notebook_path.split("/semana_04/")[0]

SILVER_NOTEBOOK = (
    f"{repo_root}/"
    "semana_04/actividades/actividad_04/daniel_guzman/silver_metadata_daniel_guzman"
)

SILVER_CONFIG_PATH = (
    f"/Workspace{repo_root}/"
    "semana_04/actividades/actividad_04/daniel_guzman/silver_config_daniel_guzman.yml"
)

print("=" * 80)
print(f"PASO 2/3 — EJECUTANDO SILVER EN ENTORNO: {environment}")
print("=" * 80)
print(f"Schema Bronze esperado : {schemas['bronze']}")
print(f"Schema Silver esperado : {schemas['silver']}")
print(f"Notebook Silver        : {SILVER_NOTEBOOK}")
print(f"Config Silver          : {SILVER_CONFIG_PATH}")
print("=" * 80)

resultado_silver = dbutils.notebook.run(
    path=SILVER_NOTEBOOK,
    timeout_seconds=1800,
    arguments={
        "environment": environment,
        "bronze_schema": schemas["bronze"],
        "silver_schema": schemas["silver"],
        "config_path": SILVER_CONFIG_PATH
    }
)

print("=" * 80)
print(f"Silver completado: {resultado_silver}")
print("=" * 80)

# COMMAND ----------

# =============================================================================
# Parte 4 — Paso 3/3: Ejecutar Gold desde el pipeline maestro
# =============================================================================

GOLD_NOTEBOOK = (
    f"{repo_root}/"
    "semana_04/proyecto/daniel_guzman/gold_notebook"
)

print("=" * 80)
print(f"PASO 3/3 — EJECUTANDO GOLD EN ENTORNO: {environment}")
print("=" * 80)
print(f"Schema Silver esperado : {schemas['silver']}")
print(f"Schema Gold esperado   : {schemas['gold']}")
print(f"Notebook Gold          : {GOLD_NOTEBOOK}")
print("=" * 80)

resultado_gold = dbutils.notebook.run(
    path=GOLD_NOTEBOOK,
    timeout_seconds=1800,
    arguments={
        "environment": environment,
        "silver_schema": schemas["silver"],
        "gold_schema": schemas["gold"]
    }
)

print("=" * 80)
print(f"Gold completado: {resultado_gold}")
print("=" * 80)

# COMMAND ----------

display(spark.sql("SHOW TABLES IN silver_dev"))

for tabla in ["silver_dev.transactions", "silver_dev.users"]:
    print("=" * 80)
    print(tabla)
    print(f"Filas: {spark.table(tabla).count():,}")
    print("=" * 80)

# COMMAND ----------

# =============================================================================
# Parte 5 — Verificación final end-to-end Bronze → Silver → Gold
# =============================================================================

from pyspark.sql import Row

print("=" * 80)
print("VERIFICACIÓN FINAL END-TO-END")
print("=" * 80)
print(f"Environment   : {environment}")
print(f"Bronze schema : {schemas['bronze']}")
print(f"Silver schema : {schemas['silver']}")
print(f"Gold schema   : {schemas['gold']}")
print("=" * 80)

tablas_verificacion = [
    {
        "capa": "Bronze",
        "tabla": f"{schemas['bronze']}.transactions",
        "descripcion": "Transacciones crudas"
    },
    {
        "capa": "Bronze",
        "tabla": f"{schemas['bronze']}.users",
        "descripcion": "Usuarios crudos"
    },
    {
        "capa": "Silver",
        "tabla": f"{schemas['silver']}.transactions",
        "descripcion": "Transacciones transformadas"
    },
    {
        "capa": "Silver",
        "tabla": f"{schemas['silver']}.users",
        "descripcion": "Usuarios transformados"
    },
    {
        "capa": "Gold",
        "tabla": f"{schemas['gold']}.reporte_fraude_diario",
        "descripcion": "Reporte diario de fraude"
    }
]

resultados = []

for item in tablas_verificacion:
    capa = item["capa"]
    tabla = item["tabla"]
    descripcion = item["descripcion"]

    try:
        filas = spark.table(tabla).count()
        estado = "OK"

        print(
            f"OK  | {capa:6s} | {tabla:45s} | {filas:>12,} filas | {descripcion}"
        )

    except Exception as error:
        filas = 0
        estado = f"ERROR: {str(error)[:300]}"

        print(
            f"ERR | {capa:6s} | {tabla:45s} | {estado}"
        )

    resultados.append(
        Row(
            capa=capa,
            tabla=tabla,
            descripcion=descripcion,
            filas=filas,
            estado=estado
        )
    )

print("=" * 80)

df_verificacion = spark.createDataFrame(resultados)

display(df_verificacion)

errores = [r for r in resultados if r.estado != "OK"]

if errores:
    raise Exception(
        "La verificación final encontró errores. Revisar la tabla de resultados."
    )

print("=" * 80)
print("PIPELINE END-TO-END COMPLETADO CORRECTAMENTE")
print("=" * 80)
print(f"Environment : {environment}")
print(f"Bronze      : {schemas['bronze']}")
print(f"Silver      : {schemas['silver']}")
print(f"Gold        : {schemas['gold']}")
print("=" * 80)

dbutils.notebook.exit(
    f"OK: Pipeline end-to-end completado | environment={environment} | "
    f"bronze={schemas['bronze']} | silver={schemas['silver']} | gold={schemas['gold']}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Análisis de diferencias entre entornos
# MAGIC
# MAGIC Los conteos entre `dev` y `prod` deberían ser iguales en este proyecto porque ambos entornos se ejecutan sobre las mismas fuentes y aplican la misma lógica metadata-driven.
# MAGIC
# MAGIC En un escenario real podrían ser diferentes porque:
# MAGIC
# MAGIC - `dev` puede trabajar con datos de prueba o muestras reducidas.
# MAGIC - `prod` normalmente procesa el volumen completo de datos.
# MAGIC - Los entornos pueden ejecutarse en momentos diferentes.
# MAGIC - `prod` puede conservar históricos que no existen en `dev`.
# MAGIC - Pueden existir reglas de validación, retención o filtrado distintas por ambiente.

# COMMAND ----------

# =============================================================================
# Parte 7 — Diferencias entre entornos dev/prod
# =============================================================================

SCHEMAS_COMPARACION = {
    "dev": {
        "bronze": "bronze_dev",
        "silver": "silver_dev",
        "gold": "gold_dev",
    },
    "prod": {
        "bronze": "bronze",
        "silver": "silver",
        "gold": "gold",
    }
}

comparaciones = [
    ("Bronze", f"{SCHEMAS_COMPARACION['dev']['bronze']}.transactions", f"{SCHEMAS_COMPARACION['prod']['bronze']}.transactions"),
    ("Silver", f"{SCHEMAS_COMPARACION['dev']['silver']}.transactions", f"{SCHEMAS_COMPARACION['prod']['silver']}.transactions"),
    ("Gold", f"{SCHEMAS_COMPARACION['dev']['gold']}.reporte_fraude_diario", f"{SCHEMAS_COMPARACION['prod']['gold']}.reporte_fraude_diario"),
]

resultados_comparacion = []

print("=" * 80)
print("COMPARACIÓN ENTRE ENTORNOS DEV Y PROD")
print("=" * 80)

for capa, tabla_dev, tabla_prod in comparaciones:
    try:
        n_dev = spark.table(tabla_dev).count()
        n_prod = spark.table(tabla_prod).count()
        estado = "OK" if n_dev == n_prod else "DIFERENCIA"

        print(
            f"{capa:6s} | dev={n_dev:>12,} | prod={n_prod:>12,} | {estado}"
        )

        resultados_comparacion.append({
            "capa": capa,
            "tabla_dev": tabla_dev,
            "tabla_prod": tabla_prod,
            "filas_dev": n_dev,
            "filas_prod": n_prod,
            "estado": estado
        })

    except Exception as e:
        print(f"{capa:6s} | ERROR | {str(e)[:300]}")

        resultados_comparacion.append({
            "capa": capa,
            "tabla_dev": tabla_dev,
            "tabla_prod": tabla_prod,
            "filas_dev": None,
            "filas_prod": None,
            "estado": f"ERROR: {str(e)[:300]}"
        })

print("=" * 80)

df_comparacion = spark.createDataFrame(resultados_comparacion)
display(df_comparacion)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Análisis final — Reporte Gold de fraude
# MAGIC
# MAGIC Con la tabla `gold.reporte_fraude_diario` generada en el entorno productivo, se responden las preguntas analíticas finales del proyecto.

# COMMAND ----------

# =============================================================================
# Análisis final — Gold
# =============================================================================

print("=" * 80)
print("ANÁLISIS FINAL GOLD — PROD")
print("=" * 80)

gold_prod_table = "gold.reporte_fraude_diario"

if not spark.catalog.tableExists(gold_prod_table):
    raise Exception(f"No existe la tabla requerida: {gold_prod_table}")

print(f"Tabla analizada: {gold_prod_table}")
print(f"Filas: {spark.table(gold_prod_table).count():,}")
print("=" * 80)

display(spark.table(gold_prod_table))

# COMMAND ----------

# =============================================================================
# 1. Día con mayor número de transacciones fraudulentas
# =============================================================================

df_top_dias_fraude = spark.sql("""
    SELECT
        fecha,
        transacciones_fraude,
        tasa_fraude
    FROM gold.reporte_fraude_diario
    ORDER BY transacciones_fraude DESC
    LIMIT 5
""")

display(df_top_dias_fraude)

# COMMAND ----------

# =============================================================================
# 2. Tasa de fraude promedio del dataset
# =============================================================================

df_tasa_promedio = spark.sql("""
    SELECT
        ROUND(AVG(tasa_fraude), 6) AS tasa_fraude_promedio,
        ROUND(AVG(tasa_fraude) * 100, 4) AS tasa_fraude_promedio_pct
    FROM gold.reporte_fraude_diario
""")

display(df_tasa_promedio)

# COMMAND ----------

# =============================================================================
# 3. Mes con mayor número de transacciones fraudulentas
# =============================================================================

df_fraude_mes = spark.sql("""
    SELECT
        MONTH(fecha) AS mes,
        SUM(transacciones_fraude) AS total_fraude_mes,
        ROUND(AVG(tasa_fraude), 6) AS tasa_fraude_promedio_mes
    FROM gold.reporte_fraude_diario
    GROUP BY MONTH(fecha)
    ORDER BY total_fraude_mes DESC
""")

display(df_fraude_mes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resultados del análisis final
# MAGIC
# MAGIC La tabla Gold productiva `gold.reporte_fraude_diario` fue generada correctamente con un total de **3,591 registros diarios**.
# MAGIC
# MAGIC ### 1. Día con mayor número de transacciones fraudulentas
# MAGIC
# MAGIC El día con mayor número de transacciones fraudulentas fue **2013-10-19**, con **51 transacciones fraudulentas** y una tasa de fraude de **0.01356**.
# MAGIC
# MAGIC ### 2. Tasa de fraude promedio del dataset
# MAGIC
# MAGIC La tasa de fraude promedio del dataset fue de **0.001031**, equivalente a **0.1031%**.
# MAGIC
# MAGIC Esto indica que, en promedio, aproximadamente **0.1031%** de las transacciones diarias fueron clasificadas como fraudulentas.
# MAGIC
# MAGIC ### 3. Mes con mayor número de transacciones fraudulentas
# MAGIC
# MAGIC El mes con mayor número de transacciones fraudulentas fue el **mes 8**, con un total de **1,328 transacciones fraudulentas**.
# MAGIC
# MAGIC La tasa promedio de fraude para ese mes fue de **0.001135**.
# MAGIC
# MAGIC ### Conclusión
# MAGIC
# MAGIC El pipeline end-to-end permitió procesar los datos desde Bronze hasta Gold usando una arquitectura metadata-driven y separación por entornos `dev` y `prod`.
# MAGIC
# MAGIC Los conteos entre ambientes fueron consistentes:
# MAGIC
# MAGIC - Bronze: `13,305,915` registros en `dev` y `prod`.
# MAGIC - Silver: `13,305,915` registros en `dev` y `prod`.
# MAGIC - Gold: `3,591` registros diarios en `dev` y `prod`.
# MAGIC
# MAGIC Esto confirma que el pipeline ejecuta correctamente la misma lógica en ambos entornos y que la capa Gold produce una tabla analítica lista para responder preguntas de negocio sobre fraude.

# COMMAND ----------

# =============================================================================
# Salida final del pipeline maestro
# =============================================================================

try:
    environment_final = environment
except NameError:
    try:
        environment_final = dbutils.widgets.get("environment").strip().lower()
    except Exception:
        environment_final = "dev"

schemas_final = {
    "dev": {
        "bronze": "bronze_dev",
        "silver": "silver_dev",
        "gold": "gold_dev",
    },
    "prod": {
        "bronze": "bronze",
        "silver": "silver",
        "gold": "gold",
    }
}

if environment_final not in schemas_final:
    raise ValueError(
        f"Environment inválido: {environment_final}. Valores permitidos: dev | prod"
    )

schemas = schemas_final[environment_final]

print("=" * 80)
print("PIPELINE END-TO-END COMPLETADO CORRECTAMENTE")
print("=" * 80)
print(f"Environment : {environment_final}")
print(f"Bronze      : {schemas['bronze']}")
print(f"Silver      : {schemas['silver']}")
print(f"Gold        : {schemas['gold']}")
print("=" * 80)

dbutils.notebook.exit(
    f"OK: Pipeline end-to-end completado | environment={environment_final} | "
    f"bronze={schemas['bronze']} | silver={schemas['silver']} | gold={schemas['gold']}"
)

# COMMAND ----------

# =============================================================================
# Checklist estricto de tablas requeridas por el proyecto
# =============================================================================

tablas_requeridas = [
    "bronze_dev.transactions",
    "bronze_dev.users",
    "bronze_dev.cards",
    "bronze_dev.mcc_codes",
    "bronze_dev.fraud_labels",
    "silver_dev.transactions",
    "silver_dev.users",
    "silver_dev.cards",
    "gold_dev.reporte_fraude_diario",
    "bronze.transactions",
    "bronze.users",
    "bronze.cards",
    "bronze.mcc_codes",
    "bronze.fraud_labels",
    "silver.transactions",
    "silver.users",
    "silver.cards",
    "gold.reporte_fraude_diario",
]

print("=" * 80)
print("CHECKLIST ESTRICTO DE TABLAS REQUERIDAS")
print("=" * 80)

for tabla in tablas_requeridas:
    try:
        n = spark.table(tabla).count()
        print(f"OK  | {tabla:40s} | {n:>12,} filas")
    except Exception as e:
        print(f"ERR | {tabla:40s} | {str(e)[:200]}")

print("=" * 80)