# Databricks notebook source
# MAGIC %sql
# MAGIC -- Celda 1: Data Product 1 - Reabastecimiento Crítico
# MAGIC -- NOTA: Si pruebas en default, usa: CREATE OR REPLACE VIEW default.mv_replenishment_alerts AS ...
# MAGIC CREATE SCHEMA IF NOT EXISTS g102_log_reabastecimiento.gold;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW g102_log_reabastecimiento.gold.mv_replenishment_alerts
# MAGIC COMMENT 'Data Product 1: Alertas de reabastecimiento crítico para materiales por debajo del stock de seguridad.'
# MAGIC AS
# MAGIC WITH stock_acumulado AS (
# MAGIC   SELECT 
# MAGIC     material_id, 
# MAGIC     descripcion, 
# MAGIC     proveedor, 
# MAGIC     categoria, 
# MAGIC     stock_seguridad, 
# MAGIC     punto_reorden, 
# MAGIC     costo_unitario_usd,
# MAGIC     SUM(cantidad) AS stock_actual
# MAGIC   FROM g102_log_reabastecimiento.silver.silver_movimientos_consignacion
# MAGIC   GROUP BY material_id, descripcion, proveedor, categoria, stock_seguridad, punto_reorden, costo_unitario_usd
# MAGIC )
# MAGIC SELECT 
# MAGIC   material_id,
# MAGIC   descripcion,
# MAGIC   proveedor,
# MAGIC   categoria,
# MAGIC   stock_actual,
# MAGIC   stock_seguridad,
# MAGIC   punto_reorden,
# MAGIC   CASE 
# MAGIC     WHEN stock_actual < stock_seguridad THEN 'CRITICO - DESABASTECIMIENTO'
# MAGIC     WHEN stock_actual < punto_reorden THEN 'REORDEN SUGERIDO'
# MAGIC     ELSE 'NORMAL'
# MAGIC   END AS estado_inventario,
# MAGIC   (punto_reorden - stock_actual) AS cantidad_a_comprar,
# MAGIC   ((punto_reorden - stock_actual) * costo_unitario_usd) AS costo_reposicion_usd
# MAGIC FROM stock_acumulado
# MAGIC WHERE stock_actual < punto_reorden;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Celda 2: Data Product 2 - Consumo Histórico y Análisis de Costos
# MAGIC -- NOTA: Si pruebas en default, usa: CREATE OR REPLACE VIEW default.mv_consumption_analysis AS ...
# MAGIC CREATE SCHEMA IF NOT EXISTS g102_log_consumos.gold;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW g102_log_consumos.gold.mv_consumption_analysis
# MAGIC COMMENT 'Data Product 2: Análisis agregado del consumo mensual y costos operativos de stock en consignación.'
# MAGIC AS
# MAGIC SELECT 
# MAGIC   date_format(fecha_movimiento, 'yyyy-MM') AS anio_mes,
# MAGIC   material_id,
# MAGIC   descripcion,
# MAGIC   proveedor,
# MAGIC   categoria,
# MAGIC   ABS(SUM(cantidad)) AS cantidad_consumida,
# MAGIC   ABS(SUM(monto_total_usd)) AS costo_consumo_usd
# MAGIC FROM g102_log_reabastecimiento.silver.silver_movimientos_consignacion
# MAGIC WHERE cantidad < 0
# MAGIC GROUP BY date_format(fecha_movimiento, 'yyyy-MM'), material_id, descripcion, proveedor, categoria;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Celda 3: Data Product 3 - Conciliación Mensual de Pagos
# MAGIC -- NOTA: Si pruebas en default, usa: CREATE OR REPLACE VIEW default.mv_monthly_conciliation AS ...
# MAGIC CREATE SCHEMA IF NOT EXISTS g102_fin_conciliacion.gold;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW g102_fin_conciliacion.gold.mv_monthly_conciliation
# MAGIC COMMENT 'Data Product 3: Conciliación de facturación mensual por documento de material y proveedor.'
# MAGIC AS
# MAGIC SELECT 
# MAGIC   date_format(fecha_movimiento, 'yyyy-MM') AS anio_mes,
# MAGIC   proveedor,
# MAGIC   documento_material,
# MAGIC   material_id,
# MAGIC   descripcion,
# MAGIC   costo_unitario_usd,
# MAGIC   ABS(SUM(cantidad)) AS cantidad_facturable,
# MAGIC   ABS(SUM(monto_total_usd)) AS monto_facturable_usd
# MAGIC FROM g102_log_reabastecimiento.silver.silver_movimientos_consignacion
# MAGIC WHERE cantidad < 0
# MAGIC GROUP BY date_format(fecha_movimiento, 'yyyy-MM'), proveedor, documento_material, material_id, descripcion, costo_unitario_usd;