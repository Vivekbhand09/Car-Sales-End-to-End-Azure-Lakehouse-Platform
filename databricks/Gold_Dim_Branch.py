# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *


# COMMAND ----------

# MAGIC %md
# MAGIC ## CREATE FLAG PARAMETER

# COMMAND ----------

dbutils.widgets.text('incremental_load','0')

# COMMAND ----------

incremental_flag=dbutils.widgets.get('incremental_load')
print(incremental_flag)

# COMMAND ----------

# MAGIC %md
# MAGIC ## CREATING DIMENSION MODEL

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fetch Relative Columns

# COMMAND ----------

df_src=spark.sql(""" select distinct(Branch_ID) as Branch_ID,BranchName
 from parquet.`abfss://silver@vivstandardisedzone.dfs.core.windows.net/carsData`""")

# COMMAND ----------

display(df_src)

# COMMAND ----------

# MAGIC %md
# MAGIC ### dim_branch Sink - Initial and Incremental (Just bring schema if table not exists)

# COMMAND ----------

if spark.catalog.tableExists('cars_catalog.gold.dim_branch'):
    
    df_sink=spark.sql(""" select dim_branch_key, Branch_ID,BranchName
    from cars_catalog.gold.dim_branch
    """)

else:

    df_sink=spark.sql(""" select 1 as dim_branch_key, Branch_ID,BranchName
    from parquet.`abfss://silver@vivstandardisedzone.dfs.core.windows.net/carsData`
    where 1=0 """)


# COMMAND ----------

display(df_sink)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Filtering New and Old Records

# COMMAND ----------

df_filter=df_src.join(df_sink,df_src['Branch_ID']==df_sink['Branch_ID'],'left').select(df_src['Branch_ID'],df_src['BranchName'],df_sink['dim_branch_key'])
display(df_filter)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Filtering Old Records

# COMMAND ----------

df_filter_old= df_filter.filter(df_filter['dim_branch_key'].isNotNull())
display(df_filter_old)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Filtering New Records

# COMMAND ----------

df_filter_new= df_filter.filter(df_filter['dim_branch_key'].isNull())
display(df_filter_new)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Surrogate Key

# COMMAND ----------

# MAGIC %md
# MAGIC **Fetching Max Surrogate Key in existing table**

# COMMAND ----------

if (incremental_flag=='0'):
    max_value=1
else:
    max_value_df=spark.sql("""SELECT MAX(dim_branch_key) FROM cars_catalog.gold.dim_branch""")
    max_value=max_value_df.collect()[0][0]+1


# COMMAND ----------

# MAGIC %md
# MAGIC **Create Surrogate Key Column and set the max surrogate key**

# COMMAND ----------

from pyspark.sql.functions import monotonically_increasing_id

df_filter_new = df_filter_new.withColumn('dim_branch_key', max_value + monotonically_increasing_id())

# COMMAND ----------

display(df_filter_new)

# COMMAND ----------

# MAGIC %md
# MAGIC **Creating Final_DF = df_filter_old + df_filter_new**

# COMMAND ----------

df_final= df_filter_old.union(df_filter_new)

print("df_filter_old_count : "+ str(df_filter_old.count()))
print("df_filter_new_count: "+ str(df_filter_new.count()))
print("df_final_count: "+ str(df_final.count()))

# COMMAND ----------

# MAGIC %md
# MAGIC **SCD TYPE - 1  (UPSERT)**

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

# Incremental Load
if spark.catalog.tableExists('cars_catalog.gold.dim_branch'):
    delta_tbl=DeltaTable.forName(spark,"cars_catalog.gold.dim_branch")
    print("Realtime Delta Merge Started")
    delta_tbl.alias('trg').merge(df_final.alias('src'),"trg.dim_branch_key==src.dim_branch_key")\
        .whenMatchedUpdateAll()\
        .whenNotMatchedInsertAll()\
        .execute()
    print("Realtime Delta Merge Completed")

# Initial Load
else:
    df_final.write.format("delta")\
        .mode("overwrite")\
        .option("path","abfss://gold@vivstandardisedzone.dfs.core.windows.net/dim_branch")\
        .saveAsTable("cars_catalog.gold.dim_branch")
    print("Initial Delta Load Completed")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from cars_catalog.gold.dim_branch