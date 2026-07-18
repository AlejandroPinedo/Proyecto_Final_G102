# Databricks notebook source
# MAGIC %run ./utils

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Product Request
# MAGIC 1. Fill in all variables in the cell below.
# MAGIC 2. Click **Run All**.
# MAGIC 3. Fix any validation errors and re-run until successful.

# COMMAND ----------

group   = "g102"
leader  = "herles.pinedo@utec.edu.pe"
members = "david.jimenez@utec.edu.pe, jose.nomberto@utec.edu.pe, kevin.luyo@utec.edu.pe, yessenia.chirinos@utec.edu.pe"

# One tuple per data product: (domain_code, domain_name, dp_name)
# domain_code : exactly 3 lowercase letters        e.g. "cmc"
# domain_name : max 20 chars, meaning of the code  e.g. "comercial"
# dp_name     : max 20 chars, data product name    e.g. "ventas"
data_products = [                                                     
    ("log", "logistica", "reabastecimiento"),                         
    ("log", "logistica", "consumos"),                                 
    ("fin", "finanzas",  "conciliacion")                              
]

# COMMAND ----------

submit_dataproduct_request(group, leader, members, data_products)