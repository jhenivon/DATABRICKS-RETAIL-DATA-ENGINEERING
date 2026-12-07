# Databricks notebook source
# MAGIC %md
# MAGIC ## Etapa 1 - Abrir um SQL Editor
# MAGIC
# MAGIC SQL Aberto e Schema de dados e tabelas acessados

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 - Validar quantidade de registros

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_registros
# MAGIC FROM ecommerce_catalog.gold.tb_gold_sales_2009_2011_final;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 - Validar quantidade de colunas tipagem de dados

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE ecommerce_catalog.gold.tb_gold_sales_2009_2011_final;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 - Amostra de dados

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM ecommerce_catalog.gold.tb_gold_sales_2009_2011_final LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 - Validar estrutura e dados

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_catalog.gold.tb_gold_sales_2009_2011_final
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fim