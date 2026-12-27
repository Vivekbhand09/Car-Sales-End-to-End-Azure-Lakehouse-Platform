# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC ## CREATE FACT TABLE

# COMMAND ----------

# MAGIC %md
# MAGIC **Reading Silver Data**

# COMMAND ----------

df_silver=spark.sql(""" select * from parquet.`abfss://silver@vivstandardisedzone.dfs.core.windows.net/carsData`
 """)

# COMMAND ----------

display(df_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC **Reading all the DIM TABLES**

# COMMAND ----------

df_dealer= spark.sql("""SELECT * FROM cars_catalog.gold.dim_dealer """)

df_date= spark.sql("""SELECT * FROM cars_catalog.gold.dim_date """)

df_branch= spark.sql("""SELECT * FROM cars_catalog.gold.dim_branch """)

df_model= spark.sql("""SELECT * FROM cars_catalog.gold.dim_model """)

# COMMAND ----------

# MAGIC %md
# MAGIC **Bringing keys to fact table**

# COMMAND ----------

df_fact=df_silver.join(df_branch,df_silver['Branch_ID']==df_branch['Branch_ID'],'left')\
                .join(df_dealer,df_silver['Dealer_ID']==df_dealer['Dealer_ID'],'left')\
                .join(df_model,df_silver['Model_ID']==df_model['Model_ID'],'left')\
                .join(df_date,df_silver['Date_ID']==df_date['Date_ID'],'left')\
                .select(df_silver['Revenue'],
                        df_silver['Units_Sold'],
                        df_silver['RevPerUnit'],
                        df_branch['dim_branch_key'],
                        df_dealer['dim_dealer_key'],
                        df_model['dim_model_key'],
                        df_date['dim_date_key']) 
                
print("df_final_count : "+ str(df_fact.count()))                

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

# Incremental Load
if spark.catalog.tableExists('cars_catalog.gold.fact_sales'):
    delta_tbl=DeltaTable.forName(spark,"cars_catalog.gold.fact_sales")
    print("Realtime Delta Merge Started")
    delta_tbl.alias('trg').merge(df_fact.alias('src'),"trg.dim_branch_key==src.dim_branch_key and trg.dim_dealer_key==src.dim_dealer_key and trg.dim_model_key==src.dim_model_key and trg.dim_date_key==src.dim_date_key")\
        .whenMatchedUpdateAll()\
        .whenNotMatchedInsertAll()\
        .execute()
    print("Realtime Delta Merge Completed")

# Initial Load
else:
    df_fact.write.format("delta")\
        .mode("overwrite")\
        .option("path","abfss://gold@vivstandardisedzone.dfs.core.windows.net/fact_sales")\
        .saveAsTable("cars_catalog.gold.fact_sales")
    print("Initial Delta Load Completed")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from cars_catalog.gold.fact_sales