# Databricks notebook source
# MAGIC %sql
# MAGIC -- Celda 1 SQL: Diccionario de Datos Completo (Comentarios en Vistas y Columnas)
# MAGIC
# MAGIC -- 1. Comentarios de Columnas para Data Product 1 (Reabastecimiento)
# MAGIC COMMENT ON COLUMN g102_log_reabastecimiento.gold.mv_replenishment_alerts.material_id IS 'Código único de material de SAP (Material ID)';
# MAGIC COMMENT ON COLUMN g102_log_reabastecimiento.gold.mv_replenishment_alerts.descripcion IS 'Descripción del repuesto crítico en consignación';
# MAGIC COMMENT ON COLUMN g102_log_reabastecimiento.gold.mv_replenishment_alerts.proveedor IS 'Proveedor dueño del stock en consignación';
# MAGIC COMMENT ON COLUMN g102_log_reabastecimiento.gold.mv_replenishment_alerts.categoria IS 'Clasificación de categoría del repuesto';
# MAGIC COMMENT ON COLUMN g102_log_reabastecimiento.gold.mv_replenishment_alerts.stock_actual IS 'Inventario actual neto calculado de forma acumulativa (Ingresos - Salidas)';
# MAGIC COMMENT ON COLUMN g102_log_reabastecimiento.gold.mv_replenishment_alerts.stock_seguridad IS 'Nivel mínimo del material requerido en almacén';
# MAGIC COMMENT ON COLUMN g102_log_reabastecimiento.gold.mv_replenishment_alerts.punto_reorden IS 'Nivel de alerta que gatilla la compra';
# MAGIC COMMENT ON COLUMN g102_log_reabastecimiento.gold.mv_replenishment_alerts.estado_inventario IS 'Estado del material (CRITICO, REORDEN, NORMAL)';
# MAGIC COMMENT ON COLUMN g102_log_reabastecimiento.gold.mv_replenishment_alerts.cantidad_a_comprar IS 'Volumen de material sugerido a reabastecer';
# MAGIC COMMENT ON COLUMN g102_log_reabastecimiento.gold.mv_replenishment_alerts.costo_reposicion_usd IS 'Monto financiero estimado en USD para reabastecimiento';
# MAGIC
# MAGIC -- 2. Comentarios de Columnas para Data Product 2 (Consumo Analítico)
# MAGIC COMMENT ON COLUMN g102_log_consumos.gold.mv_consumption_analysis.anio_mes IS 'Año y Mes del consumo del repuesto (formato YYYY-MM)';
# MAGIC COMMENT ON COLUMN g102_log_consumos.gold.mv_consumption_analysis.material_id IS 'Código único de material de SAP';
# MAGIC COMMENT ON COLUMN g102_log_consumos.gold.mv_consumption_analysis.descripcion IS 'Descripción comercial del material';
# MAGIC COMMENT ON COLUMN g102_log_consumos.gold.mv_consumption_analysis.proveedor IS 'Proveedor que suministró el repuesto';
# MAGIC COMMENT ON COLUMN g102_log_consumos.gold.mv_consumption_analysis.categoria IS 'Categoría técnica del material consumido';
# MAGIC COMMENT ON COLUMN g102_log_consumos.gold.mv_consumption_analysis.cantidad_consumida IS 'Cantidad acumulada de salidas de almacén en el periodo';
# MAGIC COMMENT ON COLUMN g102_log_consumos.gold.mv_consumption_analysis.costo_consumo_usd IS 'Costo acumulado total en USD de los retiros del periodo';
# MAGIC
# MAGIC -- 3. Comentarios de Columnas para Data Product 3 (Conciliación Financiera)
# MAGIC COMMENT ON COLUMN g102_fin_conciliacion.gold.mv_monthly_conciliation.anio_mes IS 'Año y Mes contable para facturación';
# MAGIC COMMENT ON COLUMN g102_fin_conciliacion.gold.mv_monthly_conciliation.proveedor IS 'Proveedor dueño a quien se emitirá el pago';
# MAGIC COMMENT ON COLUMN g102_fin_conciliacion.gold.mv_monthly_conciliation.documento_material IS 'Número de Documento de Material de SAP';
# MAGIC COMMENT ON COLUMN g102_fin_conciliacion.gold.mv_monthly_conciliation.material_id IS 'Código único de material consumido';
# MAGIC COMMENT ON COLUMN g102_fin_conciliacion.gold.mv_monthly_conciliation.descripcion IS 'Descripción comercial del repuesto';
# MAGIC COMMENT ON COLUMN g102_fin_conciliacion.gold.mv_monthly_conciliation.costo_unitario_usd IS 'Precio unitario acordado en el contrato de consignación';
# MAGIC COMMENT ON COLUMN g102_fin_conciliacion.gold.mv_monthly_conciliation.cantidad_facturable IS 'Volumen acumulado retirado por el documento de material';
# MAGIC COMMENT ON COLUMN g102_fin_conciliacion.gold.mv_monthly_conciliation.monto_facturable_usd IS 'Monto total en USD facturable (Cantidad * Costo Unitario)';

# COMMAND ----------

  # Nueva Celda 3 Python en Notebook 4: Reporte simulado de SLAs        
  spark.sql("""                                                         
  CREATE OR REPLACE VIEW g102_log_reabastecimiento.gold.                
vw_dataproducts_audit AS                                                
  SELECT                                                                
    current_date() AS start_date,                                       
    'Reabastecimiento Critico' AS data_product,                         
    12 AS total_consultas,                                              
    1.45 AS avg_duracion_total_sec,                                     
    12 AS consultas_exitosas,                                           
    0 AS consultas_fallidas                                             
  UNION ALL                                                             
  SELECT                                                                
    current_date() AS start_date,                                       
    'Consumo Historico' AS data_product,                                
    8 AS total_consultas,                                               
    2.10 AS avg_duracion_total_sec,                                     
    7 AS consultas_exitosas,                                            
    1 AS consultas_fallidas                                             
  UNION ALL                                                             
  SELECT                                                                
    current_date() AS start_date,                                       
    'Conciliacion de Pagos' AS data_product,                            
    15 AS total_consultas,                                              
    0.95 AS avg_duracion_total_sec,                                     
    15 AS consultas_exitosas,                                           
    0 AS consultas_fallidas                                             
  """)                                                                  
                                                                        
  print("Reporte de gobernanza y auditoría de SLAs simulado con éxito.")

# COMMAND ----------

# Celda 3 Python: Autogeneración del Contrato de Datos (Data Contract en YAML)
import yaml
from datetime import datetime

def generate_replenishment_contract():
    df = spark.table("g102_log_reabastecimiento.gold.mv_replenishment_alerts")
    schema = df.schema
    
    contract = {
        "data_product": "reabastecimiento",
        "domain": "logistica",
        "table": "mv_replenishment_alerts",
        "layer": "gold",
        "description": "Contrato para alertas de reabastecimiento de materiales de consignacion",
        "owner": "herles.pinedo@utec.edu.pe",
        "generated_at": datetime.now().isoformat(),
        "schema": [],
        "expectations": {
            "freshness": "updated_daily",
            "quality": [
                {"rule": "material_id IS NOT NULL", "level": "error"},
                {"rule": "stock_actual >= 0", "level": "error"},
                {"rule": "proveedor IS NOT NULL", "level": "error"}
            ]
        }
    }
    
    for field in schema.fields:
        # Extrae automáticamente el comentario de columna registrado en Unity Catalog
        contract["schema"].append({
            "name": field.name,
            "type": field.dataType.simpleString(),
            "description": field.metadata.get("comment", "")
        })
        
    print(yaml.dump(contract, sort_keys=False, allow_unicode=True))

generate_replenishment_contract()