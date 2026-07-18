# Databricks notebook source
# MAGIC %sql
# MAGIC -- Celdas SQL iniciales en Notebook 2 para crear funciones de seguridad en el esquema silver
# MAGIC -- NOTA: Si estás probando en default, cambia "g102_log_reabastecimiento.silver" por "default"
# MAGIC CREATE OR REPLACE FUNCTION g102_log_reabastecimiento.silver.encrypt_col(col_name STRING)
# MAGIC RETURNS STRING
# MAGIC COMMENT 'Cifra datos sensibles usando AES'
# MAGIC RETURN SELECT base64(aes_encrypt(col_name, '1234567890abcdef', 'ECB')) AS col_name;
# MAGIC
# MAGIC CREATE OR REPLACE FUNCTION g102_log_reabastecimiento.silver.decrypt_col(col_name STRING)
# MAGIC RETURNS STRING
# MAGIC COMMENT 'Descifra datos cifrados'
# MAGIC RETURN SELECT aes_decrypt(unbase64(col_name), '1234567890abcdef', 'ECB') AS col_name;
# MAGIC
# MAGIC -- Usamos el nombre de columna limpio 'User_Name' con guion bajo
# MAGIC CREATE OR REPLACE FUNCTION g102_log_reabastecimiento.silver.pii_mask_user(col_name STRING)
# MAGIC RETURNS STRING
# MAGIC COMMENT 'Enmascara el usuario responsable de almacén si no pertenece al grupo administrador'
# MAGIC RETURN SELECT CASE WHEN is_member('utec-admin') THEN col_name ELSE mask(col_name) END AS col_name;

# COMMAND ----------

# Celda Python en Notebook 2
from pyspark.sql.functions import col, to_date, lit, expr, coalesce

# NOTA: Si pruebas en default, cambia estas tablas por "default.bronze_movimientos_sap" y "default.bronze_maestro_materiales"
df_mov = spark.table("g102_log_reabastecimiento.bronze.bronze_movimientos_sap")

# Renombramos la descripción y removemos los metadatos de ingesta del maestro para evitar ambigüedades en el JOIN
df_maestro = spark.table("g102_log_reabastecimiento.bronze.bronze_maestro_materiales") \
    .withColumnRenamed("Material_Description", "Maestro_Material_Description") \
    .drop("ingested_at", "file_source_name")

# 1. Limpieza y formateo básico (Utilizando los nombres de columnas limpios con guiones bajos)
# NOTA DE CALIDAD: Los archivos de SAP pueden exportarse con formato ISO (yyyy-MM-dd) o formato local (d/M/yyyy).
# Se utiliza coalesce con try_to_date para parsear de forma tolerante y retornar NULL ante fallas.
# Asimismo, para la cantidad (Quantity) y monto local, se aplica try_cast para tolerar inputs malformados (por desplazamientos de columnas en SAP)
# de forma que retornen NULL silenciosamente y sean atrapados por la cuarentena en lugar de romper el pipeline.
df_mov_clean = df_mov \
    .withColumn("Material_Id", col("Material").cast("string")) \
    .withColumn("Posting_Date", coalesce(
        expr("try_to_date(Posting_Date, 'yyyy-MM-dd')"),
        expr("try_to_date(Posting_Date, 'd/M/yyyy')"),
        expr("try_to_date(Posting_Date, 'M/d/yyyy')")
    )) \
    .withColumn("Qty", expr("try_cast(Quantity AS DOUBLE)")) \
    .withColumn("Amount_Loc_Cur", expr("try_cast(Amt_in_Loc_Cur_ AS DOUBLE)")) \
    .filter(col("Special_Stock") == "K")  # Filtrar solo Consignación

# 2. Cruce left join para verificar si existe el material en el maestro
df_joined = df_mov_clean.join(df_maestro, df_mov_clean.Material_Id == df_maestro.Material, "left")

# Regla de desvío a Cuarentena
# Criterios de falla: Cantidad nula/cero, proveedor desconocido, o fecha no parseada (nula)
condicion_cuarentena = (col("Qty").isNull()) | (col("Qty") == 0) | (col("Proveedor").isNull()) | (col("Posting_Date").isNull())

df_cuarentena = df_joined.filter(condicion_cuarentena)
df_silver_clean = df_joined.filter(~condicion_cuarentena)

# 3. Guardar tabla de Cuarentena
# NOTA: Si pruebas en default, guarda como "default.silver_movimientos_cuarentena"
# Las columnas provienen de movimientos de manera unívoca al haber limpiado/removido las del maestro antes del join
df_cuarentena.select(
    col("Material_Id"),
    col("Material_Description").alias("Description_Original"),
    col("Posting_Date"),
    col("Qty").alias("Quantity_Original"),
    col("Storage_Location"),
    lit("Cantidad nula/cero, material no registrado en maestro o fecha/cantidad invalida").alias("motivo_cuarentena"),
    col("ingested_at")
).write.format("delta").mode("append").saveAsTable("g102_log_reabastecimiento.silver.silver_movimientos_cuarentena")

# 4. Enmascaramiento PII para 'User_Name' (Usuario de SAP) usando la UDF creada
# NOTA: Si pruebas en default, cambia la UDF a "default.pii_mask_user"
df_silver_mask = df_silver_clean \
    .withColumn("usuario_sap_masked", expr("g102_log_reabastecimiento.silver.pii_mask_user(User_Name)"))

# 5. Guardar tabla Silver Enriquecida
# NOTA: Si pruebas en default, guarda como "default.silver_movimientos_consignacion"
df_silver_final = df_silver_mask.select(
    col("Material_Id").alias("material_id"),
    col("Material_Description").alias("descripcion"),
    col("Proveedor").alias("proveedor"),
    col("Categoria").alias("categoria"),
    col("Storage_Location").alias("almacen"),
    col("Posting_Date").alias("fecha_movimiento"),
    col("Qty").alias("cantidad"),
    col("Costo_Unitario_USD").alias("costo_unitario_usd"),
    (col("Qty") * col("Costo_Unitario_USD")).alias("monto_total_usd"),
    col("Stock_Seguridad").alias("stock_seguridad"),
    col("Punto_Reorden").alias("punto_reorden"),
    col("Lead_Time_Dias").alias("lead_time_dias"),
    col("usuario_sap_masked").alias("usuario_responsable"),
    col("Movement_Type_Text").alias("tipo_movimiento_texto"),
    col("Material_Document").alias("documento_material")
)

df_silver_final.write.format("delta").mode("overwrite").saveAsTable("g102_log_reabastecimiento.silver.silver_movimientos_consignacion")
print("Capa Silver procesada. Calidad, Cuarentena y Enmascaramiento PII completados.")