# Databricks notebook source
from pyspark.sql import functions as f
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, DateType, DecimalType, LongType


# COMMAND ----------

base_path = "/Volumes/banking_project/bronze/raw_data"
bank_df = spark.read.format("csv").option("header","true").load(f"{base_path}/bank_data.csv")
customer_df = spark.read.format("csv").option("header","true").load(f"{base_path}/customer_data.csv")
transaction_df = spark.read.format("csv").option("header","true").load(f"{base_path}/transaction_data.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC ## bank_data

# COMMAND ----------

# print(bank_df.printSchema())
# print("Total_Rows:",bank_df.count())

# COMMAND ----------

bank_schema = StructType([
    StructField("Branch_ID",IntegerType(),True),
    StructField("City",StringType(),True),
    StructField("Region",StringType(),True),
    StructField("Firm_Revenue",DecimalType(18,2),True),
    StructField("Expenses",DecimalType(18,2),True),
    StructField("Profit_Margin",DecimalType(18,2),True),
])


bank_df = (
        spark.read.format("csv").option("header",True).schema(bank_schema).load(f"{base_path}/bank_data.csv")
        .withColumns({"ingestion_time":f.current_timestamp(),"source_file":f.col("_metadata.file_path")})
        )

bank_df.write.mode("overwrite").option("overwriteSchema",True).format("delta").saveAsTable("banking_project.bronze.bank_data")

# COMMAND ----------

df = spark.read.table("banking_project.bronze.bank_data")
# print(df.printSchema())
# print("rows: ",df.count())
# display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Customer_Data

# COMMAND ----------

# customer_df.printSchema()

# COMMAND ----------

customer_schema = StructType([
    StructField("Customer_ID",LongType(),True),
    StructField("Age",DoubleType(),True),
    StructField("Customer_Type",StringType(),True),
    StructField("City",StringType(),True),
    StructField("Region",StringType(),True),
    StructField("Bank_Name",StringType(),True),
    StructField("Branch_ID",IntegerType(),True),
])

customer_df = (
    spark.read.format("csv").option("header",True).schema(customer_schema).load(f"{base_path}/customer_data.csv")
    .withColumns({"ingestion_time":f.current_timestamp(),"source_file":f.col("_metadata.file_path")})
)

customer_df.write.mode("overwrite").option("overwriteSchema",True).format("delta").saveAsTable("banking_project.bronze.customer_data")



# COMMAND ----------

df2= spark.read.table("banking_project.bronze.customer_data")
# print("rows:",df2.count())
# print(df2.printSchema())
# display(df2)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Transactions Data

# COMMAND ----------

# transaction_df.printSchema()

# COMMAND ----------

transaction_schema = StructType([
    StructField("Transaction_ID",LongType(),True),
    StructField("Customer_ID",LongType(),True),
    StructField("Account_Type",StringType(),True),
    StructField("Total_Balance",DecimalType(18,2),True),
    StructField("Transaction_Amount",DecimalType(18,2),True),
    StructField("Investment_Amount",DecimalType(18,2),True),
    StructField("Investment_Type",StringType(),True),
    StructField("Transaction_Date",StringType(),True),
])


transaction_df = (
    spark.read.format("csv").option("header",True).schema(transaction_schema).load(f"{base_path}/transaction_data.csv")
    .withColumns({"ingestion_time":f.current_timestamp(),"source_file":f.col("_metadata.file_path")})
)

transaction_df.write.mode("overwrite").option("overwriteSchema",True).format("delta").saveAsTable("banking_project.bronze.transaction_data")



# COMMAND ----------

df3= spark.read.table("banking_project.bronze.transaction_data")
# print("Rows: ",df3.count())
# print(df3.printSchema())
# display(df3)

# COMMAND ----------

# transaction_df.select("Transaction_ID","Transaction_Date").show(10,truncate=False)

# COMMAND ----------

# tables = ['bank_data','customer_data','transaction_data']
# for i in tables:
#     df = spark.read.table(f"banking_project.bronze.{i}")
#     print(i)
#     df.printSchema()
#     print("rows: ",df.count())
#     print("*"*100)