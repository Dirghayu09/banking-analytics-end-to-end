# Databricks notebook source
# MAGIC %md
# MAGIC #### Databricks me table ka poora naam 3 hisson me hota hai:
# MAGIC #### catalog . schema . table
# MAGIC #### banking_project . bronze . bank_data
# MAGIC
# MAGIC ##### * Catalog = sabse bada folder (poora project)
# MAGIC ##### * Schema = uske andar ka sub-folder (ek group ki tables)
# MAGIC ##### * Table = us folder ke andar ki file

# COMMAND ----------

spark.sql("create catalog if not exists banking_project")
spark.sql("create schema if not exists banking_project.bronze")
spark.sql("create schema if not exists banking_project.silver")
spark.sql("create schema if not exists banking_project.gold")
spark.sql("create volume if not exists banking_project.bronze.raw_data")

# COMMAND ----------

display(spark.sql("show schemas in  banking_project"))

# COMMAND ----------

