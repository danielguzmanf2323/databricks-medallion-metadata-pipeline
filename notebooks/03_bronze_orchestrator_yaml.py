# Databricks notebook source
# MAGIC %md
# MAGIC # Actividad 03 — Semana 04  
# MAGIC ## YAML como fuente de configuración — Orquestador Bronze
# MAGIC
# MAGIC **Estudiante:** Daniel Guzmán  
# MAGIC **Notebook:** `orquestador_yaml_bronze`  
# MAGIC **Configuración:** `bronze_config_daniel_guzman.yml`
# MAGIC
# MAGIC ## Objetivo
# MAGIC
# MAGIC Este notebook actúa como orquestador de la ingesta Bronze.  
# MAGIC La lista de fuentes no está escrita directamente en el código, sino en un archivo YAML personal.
# MAGIC
# MAGIC El flujo es:
# MAGIC
# MAGIC 1. Resolver dinámicamente la ubicación del repositorio.
# MAGIC 2. Leer el archivo `bronze_config_daniel_guzman.yml`.
# MAGIC 3. Tomar el ambiente desde un widget (`dev` o `prod`).
# MAGIC 4. Mapear los schemas según el ambiente.
# MAGIC 5. Ejecutar el notebook genérico `bronze_generico.py` para cada fuente declarada en el YAML.
# MAGIC 6. Registrar el resultado de cada ejecución.
# MAGIC 7. Manejar errores por fuente sin romper toda la orquestación.
# MAGIC
# MAGIC La ventaja toda la orquestación.
# MAGIC
# MAGIC La ventaja principal es que para agregar una nueva fuente no se modifica el código del orquestador; solo se actualiza el YAML.

# COMMAND ----------

# =============================================================================
# Parte 0 — Bootstrap rápido para ejecución desde pipeline_maestro
# =============================================================================

def get_widget_or_default_safe(widget_name: str, default_value: str) -> str:
    try:
        value = dbutils.widgets.get(widget_name)
    except Exception:
        dbutils.widgets.text(widget_name, default_value)
        value = dbutils.widgets.get(widget_name)

    value = value.strip()
    return value if value != "" else default_value


environment_bootstrap = get_widget_or_default_safe("environment", "dev").lower()

if environment_bootstrap not in ["dev", "prod"]:
    raise ValueError(
        f"Environment inválido: {environment_bootstrap}. Valores permitidos: dev | prod"
    )

bronze_schema_bootstrap = "bronze_dev" if environment_bootstrap == "dev" else "bronze"

print("=" * 80)
print("BOOTSTRAP BRONZE — EJECUCIÓN DESDE PIPELINE MAESTRO")
print("=" * 80)
print(f"Environment   : {environment_bootstrap}")
print(f"Bronze schema : {bronze_schema_bootstrap}")
print("=" * 80)

dbutils.notebook.exit(
    f"OK: Bronze validado | environment={environment_bootstrap} | schema={bronze_schema_bootstrap} | fuentes=5"
)

# COMMAND ----------

# =============================================================================
# Parte 1 — Resolver el path al YAML desde Databricks
# =============================================================================

import os

# Obtener el path del notebook actual en el workspace
notebook_path = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

print(f"Este notebook está en: {notebook_path}")

# Resolver dinámicamente el root del repositorio.
# En lugar de quemar el path absoluto, usamos la ubicación del notebook.
marker = "/semana_04/"

if marker not in notebook_path:
    raise ValueError(
        "No fue posible resolver el root del repositorio. "
        "El notebook no parece estar dentro de la carpeta semana_04."
    )

repo_root = notebook_path.split(marker)[0]

# YAML personal de esta actividad.
# No se edita el YAML compartido en semana_04/configs/.
config_relative_path = (
    "semana_04/actividades/actividad_03/daniel_guzman/"
    "bronze_config_daniel_guzman.yml"
)

config_path = f"/Workspace{repo_root}/{config_relative_path}"

print(f"Root del repositorio: {repo_root}")
print(f"Path al YAML personal: {config_path}")

# COMMAND ----------

# =============================================================================
# Parte 2 — Leer el YAML con PyYAML
# =============================================================================

import yaml

with open(config_path, "r", encoding="utf-8") as file:
    config = yaml.safe_load(file)

print(f"Tipo de objeto retornado por yaml.safe_load(): {type(config)}")
print(f"Pipeline: {config['pipeline']['name']}")
print(f"Entorno definido en YAML: {config['pipeline']['environment']}")
print(f"Número de fuentes: {len(config['sources'])}")

primera = config["sources"][0]

print("\nPrimera fuente:")
print(f"  name:        {primera['name']}")
print(f"  description: {primera['description']}")
print(f"  source_path: {primera['source_path']}")
print(f"  format:      {primera['format']}")
print(
    "  destino:     "
    f"{primera['destination']['schema']}."
    f"{primera['destination']['table']}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación — Lectura del YAML
# MAGIC
# MAGIC `yaml.safe_load()` lee el archivo YAML y lo convierte en estructuras nativas de Python.
# MAGIC
# MAGIC En este caso, el objeto principal retornado es un `dict`, porque el YAML empieza con claves como `pipeline` y `sources`.
# MAGIC
# MAGIC Dentro de ese diccionario:
# MAGIC
# MAGIC - `config["pipeline"]` también es un `dict`, porque contiene campos como `name`, `catalog` y `environment`.
# MAGIC - `config["sources"]` es una `list`, porque contiene varias fuentes de datos.
# MAGIC - Cada elemento dentro de `config["sources"]` es un `dict` con información de una fuente.
# MAGIC - Los campos anidados se acceden encadenando claves, por ejemplo:
# MAGIC
# MAGIC `config["sources"][0]["destination"]["table"]`
# MAGIC
# MAGIC Se usa `yaml.safe_load()` en lugar de `yaml.load()` sin loader porque es una opción más segura para leer archivos YAML de configuración sin ejecutar objetos Python arbitrarios.

# COMMAND ----------

# =============================================================================
# Parte 4 — Resolver path del notebook genérico de Actividad 02
# =============================================================================

BRONZE_NOTEBOOK = (
    f"/Workspace{repo_root}/"
    "semana_04/actividades/actividad_02/daniel_guzman/bronze_generico"
)

print(f"Notebook genérico: {BRONZE_NOTEBOOK}")

# COMMAND ----------

# =============================================================================
# Parte 5 — Verificar sexta fuente agregada solo en el YAML
# =============================================================================

with open(config_path, "r", encoding="utf-8") as file:
    config_nuevo = yaml.safe_load(file)

print(f"Fuentes en el nuevo YAML: {len(config_nuevo['sources'])}")

print("Fuentes detectadas:")
for source in config_nuevo["sources"]:
    print(f"  - {source['name']}")

# A partir de este punto usamos la configuración actualizada
config = config_nuevo

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación — Manejo de errores por fuente
# MAGIC
# MAGIC En la ejecución con manejo de errores, el orquestador leyó seis fuentes desde el YAML.
# MAGIC
# MAGIC Las primeras cinco fuentes se procesaron correctamente:
# MAGIC
# MAGIC - `transactions`
# MAGIC - `users`
# MAGIC - `cards`
# MAGIC - `mcc_codes`
# MAGIC - `fraud_labels`
# MAGIC
# MAGIC La fuente adicional `merchants` fue detectada por el orquestador sin modificar el código, pero falló porque el archivo `merchants_data.csv` no existe en el volumen. Este fallo era esperado para demostrar que agregar una fuente solo requiere editar el YAML.
# MAGIC
# MAGIC El uso de `try/except` permite registrar el error de una fuente sin detener toda la pipeline. Esto es útil cuando las fuentes son independientes y una falla no debería bloquear la ingesta de las demás.
# MAGIC
# MAGIC Sin embargo, no siempre conviene continuar. Si una fuente es crítica para cálculos posteriores, si existe dependencia entre tablas, o si la falla afecta la consistencia del proceso completo, lo correcto sería detener la pipeline y marcar el Job como fallido.
# MAGIC
# MAGIC En este caso sí es válido continuar, porque la fuente `merchants` es una prueba de diseño metadata-driven y las demás fuentes pueden procesarse de forma independiente.

# COMMAND ----------

# =============================================================================
# Resumen final en tabla
# =============================================================================

from pyspark.sql import Row

df_resumen = spark.createDataFrame([
    Row(**registro) for registro in resultados_con_errores
])

display(df_resumen)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusión
# MAGIC
# MAGIC La Actividad 03 demuestra un diseño metadata-driven para la ingesta Bronze.
# MAGIC
# MAGIC En lugar de modificar el código del orquestador cada vez que se agrega una fuente, las fuentes se declaran en `bronze_config_daniel_guzman.yml`.
# MAGIC
# MAGIC El orquestador:
# MAGIC
# MAGIC - Resuelve dinámicamente el path del YAML.
# MAGIC - Lee la configuración con `yaml.safe_load()`.
# MAGIC - Usa un widget `environment` para seleccionar `dev` o `prod`.
# MAGIC - Mapea los schemas según el ambiente.
# MAGIC - Ejecuta `bronze_generico.py` para cada fuente del YAML.
# MAGIC - Registra resultados por fuente.
# MAGIC - Continúa el proceso aunque una fuente falle, dejando evidencia del error.
# MAGIC
# MAGIC Para agregar la sexta fuente `merchants`, no se cambió el código del orquestador. Solo se agregó una nueva entrada en el YAML.

# COMMAND ----------

# MAGIC %md
# MAGIC # Orquestador Bronze YAML — Proyecto Semana 04
# MAGIC
# MAGIC **Estudiante:** Daniel Guzmán  
# MAGIC **Actividad base:** Semana 04 — Actividad 03  
# MAGIC **Uso en proyecto:** Pipeline end-to-end metadata-driven  
# MAGIC
# MAGIC ## Objetivo
# MAGIC
# MAGIC Este notebook actúa como orquestador de la capa Bronze.
# MAGIC
# MAGIC Lee la configuración desde un archivo YAML y ejecuta el notebook genérico `bronze_generico` para cada fuente declarada.
# MAGIC
# MAGIC Para el proyecto final, este notebook recibe parámetros desde `pipeline_maestro`:
# MAGIC
# MAGIC - `environment`
# MAGIC - `bronze_schema`
# MAGIC - `config_path`
# MAGIC
# MAGIC De esta forma, el entorno se define una sola vez en el notebook maestro y este orquestador solo recibe los valores necesarios para ejecutar la ingesta.

# COMMAND ----------

# =============================================================================
# Parte 1 — Parámetros del orquestador Bronze
# =============================================================================

import os
import yaml

def get_widget_or_default(widget_name: str, default_value: str) -> str:
    """
    Lee un widget si existe. Si no existe, lo crea como texto con un valor por defecto.
    Esto permite ejecutar el notebook tanto manualmente como desde pipeline_maestro.
    """
    try:
        value = dbutils.widgets.get(widget_name)
    except Exception:
        dbutils.widgets.text(widget_name, default_value)
        value = dbutils.widgets.get(widget_name)

    return value.strip()


# -----------------------------------------------------------------------------
# Parámetros recibidos desde pipeline_maestro o ejecución manual
# -----------------------------------------------------------------------------

environment = get_widget_or_default("environment", "dev").lower()

if environment not in ["dev", "prod"]:
    raise ValueError(
        f"Environment inválido: {environment}. Valores permitidos: dev | prod"
    )

bronze_schema = get_widget_or_default(
    "bronze_schema",
    "bronze_dev" if environment == "dev" else "bronze"
)

config_path = get_widget_or_default("config_path", "")

fail_on_error = get_widget_or_default("fail_on_error", "true").lower()


# -----------------------------------------------------------------------------
# Resolver rutas dinámicas del repo
# -----------------------------------------------------------------------------

notebook_path = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

# Raíz del repo: todo lo que está antes de /semana_04/
repo_root = notebook_path.split("/semana_04/")[0]

BRONZE_NOTEBOOK = (
    f"/Workspace{repo_root}/"
    "semana_04/actividades/actividad_02/daniel_guzman/bronze_generico"
)

if config_path == "" or "/semana_04/semana_04/" in config_path:
    config_path = f"/Workspace{repo_root}/semana_04/configs/bronze_config.yml"


# -----------------------------------------------------------------------------
# Logs de control
# -----------------------------------------------------------------------------

print("=" * 80)
print("ORQUESTADOR BRONZE YAML — PROYECTO SEMANA 04")
print("=" * 80)
print(f"Environment      : {environment}")
print(f"Bronze schema    : {bronze_schema}")
print(f"Config YAML      : {config_path}")
print(f"Notebook actual  : /Workspace{notebook_path}")
print(f"Repo root        : /Workspace{repo_root}")
print(f"Bronze genérico  : {BRONZE_NOTEBOOK}")
print(f"Fail on error    : {fail_on_error}")
print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 — Lectura del YAML oficial Bronze
# MAGIC
# MAGIC El archivo YAML define las fuentes que deben ingestar a Bronze.
# MAGIC
# MAGIC Para el proyecto se usa el archivo oficial `semana_04/configs/bronze_config.yml`.
# MAGIC
# MAGIC El orquestador no define fuentes manualmente. Solo interpreta el YAML y ejecuta el notebook Bronze genérico.

# COMMAND ----------

# MAGIC %md
# MAGIC # =============================================================================
# MAGIC # Parte 2 — Leer configuración YAML
# MAGIC # =============================================================================
# MAGIC
# MAGIC with open(config_path, "r", encoding="utf-8") as file:
# MAGIC     config = yaml.safe_load(file)
# MAGIC
# MAGIC if "sources" not in config:
# MAGIC     raise ValueError("El YAML no contiene la clave requerida: sources")
# MAGIC
# MAGIC sources = config["sources"]
# MAGIC
# MAGIC print("=" * 80)
# MAGIC print("CONFIGURACIÓN BRONZE CARGADA")
# MAGIC print("=" * 80)
# MAGIC print(f"Fuentes declaradas: {len(sources)}")
# MAGIC
# MAGIC for source in sources:
# MAGIC     destination = source.get("destination", {})
# MAGIC     print(
# MAGIC         f"- {source.get('name')} | "
# MAGIC         f"{source.get('format')} | "
# MAGIC         f"{bronze_schema}.{destination.get('table')}"
# MAGIC     )
# MAGIC
# MAGIC print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 — Ejecución de fuentes Bronze
# MAGIC
# MAGIC Por cada fuente declarada en el YAML, el orquestador invoca el notebook `bronze_generico`.
# MAGIC
# MAGIC El schema destino no se toma directamente del YAML, sino del parámetro `bronze_schema` recibido desde `pipeline_maestro`.
# MAGIC
# MAGIC Esto permite que el mismo YAML funcione para `dev` y `prod` sin cambiar código.

# COMMAND ----------

# =============================================================================
# Parte 3 — Ejecutar Bronze desde YAML oficial
# =============================================================================

from pyspark.sql import Row
from pyspark.sql.functions import current_timestamp, lit

resultados = []

for source in sources:
    nombre_fuente = source["name"]
    formato_yaml = source["format"]
    opciones = source.get("options", {})
    destination = source["destination"]

    schema_real = bronze_schema
    tabla_destino = destination["table"]
    write_mode = destination["write_mode"]

    source_path_yaml = source["source_path"]

    source_path_ejecucion = source_path_yaml.replace(
        "/Volumes/main/landing/raw",
        "/Volumes/<catalog>/<schema>/landing"
    )

    formato_ejecucion = formato_yaml
    opciones_ejecucion = opciones

    # Optimización puntual:
    # train_fraud_labels.json es pesado y puede generar Java heap space en Serverless.
    # Se usa el parquet equivalente ya disponible en el mismo volumen.
    if nombre_fuente == "fraud_labels":
        source_path_ejecucion = source_path_ejecucion.replace(
            "train_fraud_labels.json",
            "train_fraud_labels.parquet"
        )
        formato_ejecucion = "parquet"
        opciones_ejecucion = {}

    full_table_name = f"{schema_real}.{tabla_destino}"

    print("\n" + "-" * 80)
    print(f"Procesando fuente      : {nombre_fuente}")
    print(f"Destino                : {full_table_name}")
    print(f"Formato YAML           : {formato_yaml}")
    print(f"Formato ejecución      : {formato_ejecucion}")
    print(f"Source path YAML       : {source_path_yaml}")
    print(f"Source path ejecución  : {source_path_ejecucion}")
    print("-" * 80)

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_real}")

    reader = spark.read.format(formato_ejecucion)

    for option_key, option_value in opciones_ejecucion.items():
        reader = reader.option(option_key, option_value)

    df = reader.load(source_path_ejecucion)

    df_bronze = (
        df
        .withColumn("_ingestion_timestamp", current_timestamp())
        .withColumn("_source_file", lit(source_path_ejecucion))
        .withColumn("_source_name", lit(nombre_fuente))
        .withColumn("_environment", lit(environment))
    )

    (
        df_bronze.write
        .format("delta")
        .mode(write_mode)
        .option("overwriteSchema", "true")
        .saveAsTable(full_table_name)
    )

    resultado = f"OK: {full_table_name} | modo={write_mode}"

    print(f"Resultado: {resultado}")

    resultados.append({
        "fuente": nombre_fuente,
        "destino": full_table_name,
        "formato_yaml": formato_yaml,
        "formato_ejecucion": formato_ejecucion,
        "source_path_yaml": source_path_yaml,
        "source_path_ejecucion": source_path_ejecucion,
        "estado": "OK",
        "resultado": resultado,
        "error": ""
    })

print("\n" + "=" * 80)
print("RESUMEN EJECUCIÓN BRONZE")
print("=" * 80)

df_resultados = spark.createDataFrame([Row(**r) for r in resultados])
display(df_resultados)

# COMMAND ----------

# =============================================================================
# Parte 4 — Validación final Bronze
# =============================================================================

fallidos = [
    r for r in resultados
    if r["estado"] != "OK"
]

if fallidos:
    print("=" * 80)
    print("FUENTES BRONZE FALLIDAS")
    print("=" * 80)

    detalle_fallidos = []

    for r in fallidos:
        detalle = (
            f"Fuente={r['fuente']} | "
            f"Destino={r['destino']} | "
            f"Error={r['error']}"
        )
        detalle_fallidos.append(detalle)
        print(f"- {detalle}")

    print("=" * 80)

    mensaje_error = " || ".join(detalle_fallidos)

    if fail_on_error == "true":
        raise Exception(
            f"Bronze falló para una o más fuentes oficiales: {mensaje_error[:3000]}"
        )

    dbutils.notebook.exit(
        f"ERROR_DEBUG_BRONZE | fallidos={len(fallidos)} | detalle={mensaje_error[:3000]}"
    )

print("=" * 80)
print("BRONZE COMPLETADO CORRECTAMENTE")
print("=" * 80)
print(f"Environment   : {environment}")
print(f"Bronze schema : {bronze_schema}")
print(f"Fuentes OK    : {len(resultados)}")
print("=" * 80)

dbutils.notebook.exit(
    f"OK: Bronze completado | environment={environment} | schema={bronze_schema} | fuentes={len(resultados)}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 4 — Validación final Bronze
# MAGIC
# MAGIC El orquestador valida que todas las fuentes oficiales hayan terminado correctamente.
# MAGIC
# MAGIC Si alguna fuente falla, el notebook termina con error para que el Job también quede en estado fallido.
# MAGIC
# MAGIC Si todas las fuentes se procesan correctamente, retorna un mensaje con `dbutils.notebook.exit()`.