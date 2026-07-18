# Databricks notebook source
# Notebook 1: bronze_ingestion
from pyspark.sql.functions import current_timestamp, col

# 1. Configurar credenciales de acceso seguro mediante el endpoint DFS (Compatible con el cluster de la clase)
spark.conf.set(
    "fs.azure.account.key.stdemdsai.dfs.core.windows.net",
    dbutils.secrets.get(scope="stdemdsai", key="dfs_key")
)

# 2. Rutas del Azure Data Lake (Protocolo abfss para bypassear restricciones de Unity Catalog)
PATH_MOVIMIENTOS_RAW = "abfss://datalake@stdemdsai.dfs.core.windows.net/raw/airflow/G2/MB51_*.csv"
PATH_MAESTRO_RAW = "abfss://datalake@stdemdsai.dfs.core.windows.net/raw/airflow/G2/maestro_materiales.csv"

# 3. Función auxiliar para limpiar nombres de columnas
# Delta Lake no permite caracteres especiales (espacios, puntos, comas, etc.) en los nombres de las columnas
def clean_column_names(df):
    for col_name in df.columns:
        clean_name = col_name.strip() \
            .replace(" ", "_") \
            .replace(".", "_") \
            .replace(";", "_") \
            .replace("{", "") \
            .replace("}", "") \
            .replace("(", "") \
            .replace(")", "") \
            .replace("\n", "") \
            .replace("\t", "") \
            .replace("=", "")
        df = df.withColumnRenamed(col_name, clean_name)
    return df

# 4. Ingestar movimientos históricos SAP
print("Ingestando movimientos históricos de SAP...")
df_mov_raw = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(PATH_MOVIMIENTOS_RAW)

df_mov_bronze = df_mov_raw \
    .withColumn("ingested_at", current_timestamp()) \
    .withColumn("file_source_name", col("_metadata.file_path"))

# Limpiar nombres de columnas antes de escribir en Delta
df_mov_bronze = clean_column_names(df_mov_bronze)

# NOTA: Cambiar temporalmente a "default.bronze_movimientos_sap" para pruebas si el catálogo g102 no está creado aún
df_mov_bronze.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("g102_log_reabastecimiento.bronze.bronze_movimientos_sap")

# 5. Ingestar maestro de materiales
print("Ingestando maestro de materiales...")
df_maestro_raw = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(PATH_MAESTRO_RAW)

df_maestro_bronze = df_maestro_raw \
    .withColumn("ingested_at", current_timestamp()) \
    .withColumn("file_source_name", col("_metadata.file_path"))

# Limpiar nombres de columnas antes de escribir en Delta
df_maestro_bronze = clean_column_names(df_maestro_bronze)

# NOTA: Cambiar temporalmente a "default.bronze_maestro_materiales" para pruebas
df_maestro_bronze.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("g102_log_reabastecimiento.bronze.bronze_maestro_materiales")

print("Capa Bronze completada con éxito.")