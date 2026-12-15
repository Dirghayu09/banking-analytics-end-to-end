# Databricks notebook source
from pyspark.sql import functions as f

# COMMAND ----------

# MAGIC %md
# MAGIC # Step 1  Read Bronze tables

# COMMAND ----------

bank  = spark.read.table("banking_project.bronze.bank_data")
customer = spark.read.table("banking_project.bronze.customer_data")
transaction = spark.read.table("banking_project.bronze.transaction_data")

# bank.printSchema()
# customer.printSchema()
# transaction.printSchema()

# print("Bank: ",bank.count())
# print("Customer: ",customer.count())
# print("Transaction: ",transaction.count())


# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2  Null Checking
# MAGIC

# COMMAND ----------

def null_counts(df):
    return df.select(
        [f.count(f.when(f.col(c).isNull(),1)).alias(c)for c in df.columns]
    )

# COMMAND ----------

# print("bank null counts")
# null_counts(bank).show()

# print("customer null counts")
# null_counts(customer).show()

# print("transaction null counts")
# null_counts(transaction).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 Duplicate detection

# COMMAND ----------

# MAGIC %md
# MAGIC 1. Before cleaning nulls, we should check whether primary keys contain duplicates.

# COMMAND ----------

def duplicate_count(df,pk):
    return (
        df.groupBy(pk).count().filter(f.col("count")>1)
    )

# COMMAND ----------

# print("BANK DUPLICATES")
# duplicate_count(bank,"Branch_ID").show()

# print("CUSTOMER DUPLICATES")
# duplicate_count(customer,"Customer_ID").show()

# print("TRANSACTION DUPLICATES")
# duplicate_count(transaction,"Transaction_ID").show()

# print("Bank Final Check: ",bank.count()-bank.select("Branch_ID").distinct().count())
# print("Customer Final Check:",customer.count()-customer.select("Customer_ID").distinct().count())
# print("Transaction Final Check: ",transaction.count() - transaction.select("Transaction_ID").distinct().count())

# COMMAND ----------

# MAGIC %md
# MAGIC #### here if found duplciates record then i have 3 way to handle this
# MAGIC #### Scenario A: Exact duplicate records then remove this records
# MAGIC ###### -> customer_clean = customer.dropDuplicates()
# MAGIC
# MAGIC #### Scenario B: Same primary key, different information
# MAGIC ##### Now you need a business rule.
# MAGIC ##### here ingestion_time indeicates which is latest record
# MAGIC
# MAGIC from pyspark.sql.import Window
# MAGIC win = Window.partitionBy("Customer_ID").orderBy(f.col("ingestion_time").desc())
# MAGIC
# MAGIC customer_clean = (
# MAGIC     customer.withColumn("rn",f.row_number().over(win)).filter(f.col("rn")==1).drop("rn")
# MAGIC )
# MAGIC
# MAGIC
# MAGIC #### Scenario C: Duplicate caused by repeated ingestion
# MAGIC
# MAGIC ##### The same records were loaded multiple times because a pipeline ran again.
# MAGIC
# MAGIC Solution:
# MAGIC - Identify the source or batch.
# MAGIC - Make the ingestion process idempotent.
# MAGIC - Use appropriate Delta Lake MERGE logic to insert new records and update existing records.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4 Foreign Key Validation

# COMMAND ----------

# check invalid branh_id
invalid_brach = (customer.join(bank, on="Branch_ID", how='left_anti'))
# print("Invalid Branch: ",invalid_brach.count())


# check invalid customer_id
invalid_customer = transaction.join(customer, on='Customer_ID',how='left_anti')
# print("Invalid Customer: ",invalid_customer.count())




# COMMAND ----------

# MAGIC %md
# MAGIC Interview answer
# MAGIC "If I find foreign key violations, I identify orphan records using LEFT ANTI JOIN. I investigate whether the parent record is missing or the foreign key is incorrect. Depending on business rules, I correct, reload, or quarantine the records. I don't blindly delete financial transactions."

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Handling Missing Values

# COMMAND ----------


# print("bank null counts")
# null_counts(bank).show()

# print("customer null counts")
# null_counts(customer).show()


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ####Bank ->	Firm_Revenue -> 	50
# MAGIC ####Customer ->	Age	-> 500
# MAGIC ####Customer ->	Customer_Type ->	500
# MAGIC ####Customer ->	City -> 500

# COMMAND ----------

# MAGIC %md
# MAGIC Before deciding how to clean them, let's inspect some examples.

# COMMAND ----------

# display(bank.filter(f.col("Firm_Revenue").isNull()))

# COMMAND ----------

# display(
#     customer.filter(
#         f.col("Age").isNull() | f.col("Customer_Type").isNull() | f.col("City").isNull()
#     )
# )



# COMMAND ----------

# MAGIC %md
# MAGIC #### Step 5A – Investigate missing values

# COMMAND ----------

# bank.groupBy("Firm_Revenue").count().orderBy(f.col("count")).display()

# COMMAND ----------

# 1. Check Age distribution
# customer.groupBy("Age").count().orderBy("Age").display()

# COMMAND ----------

# Customer_Type Distibution
# customer.groupBy("Customer_Type").count().orderBy(f.col("count")).display()

# COMMAND ----------

# city distribution
# customer.groupBy("City").count().orderBy(f.col("count")).display(50)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5B – Our cleaning decisions

# COMMAND ----------

# For age we use median, coz usually mean is less affected to high and low values of age
median_age = customer.select(f.median("Age")).first()[0]

# fill missing values

#1st way
customer_clean = (
    customer
    .fillna({"Age":median_age})
    .fillna({"Customer_Type":"Unknown"})
    .fillna({"City":"Unknown"})

)


# 2nd way 

    # coalesce
    # If Age is not NULL → keep the original Age.
    # If Age is NULL → use the median value.

# customer_clean = (
#     customer.withColumns({
#         "Age": f.coalesce(f.col("Age"),f.lit(median_age)),
#         "Customer_Type": f.coalesce(f.col("Customer_Type"), f.lit("Unknown")),
#         "City": f.coalesce(f.col("City"), f.lit("Unknown"))
#     })
# )






# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5C: Validate the cleaned data

# COMMAND ----------

# print("OG Customer Count: ",customer.count())
# print("Customer Count: ",customer_clean.count())
# #check null counts
# null_counts(customer_clean).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Bank table cleaning

# COMMAND ----------

# MAGIC %md
# MAGIC #### First, let's understand the data before deciding how to fill those missing values.

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Step 6.1: Calculate mean and median
# MAGIC ##### -> Mean: Average revenue.
# MAGIC ##### -> Median: Middle revenue value.
# MAGIC ##### -> Min/Max: Understand the revenue range.

# COMMAND ----------

# bank.select(
#     f.min("Firm_Revenue").alias("Min_Revenue"),
#     f.max("Firm_Revenue").alias("Max_Revenue"),
#     f.round(f.mean("Firm_Revenue"),2).alias("Mean_Revenue"),
#     f.median("Firm_Revenue").alias("Median_Revenue")
#     # f.expr("percentile_approx(Firm_Revenue,0.5)").alias("Median_Revenue")
# ).show()



# COMMAND ----------

# MAGIC %md
# MAGIC #### Step 2: Inspect missing revenue records

# COMMAND ----------

# bank.filter(f.col("Firm_Revenue").isNull()).select("Branch_ID","City","Region","Firm_Revenue","Expenses","Profit_Margin").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Step 3 : Create cleaned Bank DataFrame
# MAGIC ##### Firm_Revenue is financial data, my recommendation is to retain NULL rather than automatically filling it with median or zero, unless the business provides an approved imputation rule.

# COMMAND ----------

bank_clean = bank
# print("og rows: ",bank.count())
# print("clean rows: ",bank_clean.count())
# null_counts(bank_clean).show()

# COMMAND ----------

# MAGIC %md
# MAGIC # Standardization

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: Bank string standardization

# COMMAND ----------

# bank_clean.show(5,truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Check for extra spaces and empty strings

# COMMAND ----------

# bank_clean.select(
#         f.count(f.when(f.col("City")!=f.trim(f.col("City")),1)).alias("City Extra Space"),
#         f.count(f.when(f.col("Region")!=f.trim(f.col("Region")),1)).alias("Region Extra Space"),
#         f.count(f.when(f.trim(f.col("City"))=="",1)).alias("City_Empty"),
#         f.count(f.when(f.trim(f.col("Region"))=="",1)).alias("Region_Empty")
# ).show()



# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Create bank_clean

# COMMAND ----------

silver_bank_df = (

    bank_clean.withColumns({
        "Branch_ID": f.col("Branch_ID"),
        "City": f.initcap(f.trim(f.regexp_replace(f.col("City"),"\\s+"," "))),
        "Region": f.initcap(f.trim(f.regexp_replace(f.col("Region"),"\\s+"," "))),
        "Firm_Revenue": f.col("Firm_Revenue"),
        "Expenses": f.col("Expenses"),
        "Profit_Margin": f.col("Profit_Margin")
    })
    .drop("ingestion_time","source_file")
)
# silver_bank_df.show(truncate=False)
# print(silver_bank_df.count())
# silver_bank_df.printSchema()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4 Customer String Standardization 

# COMMAND ----------

# customer_clean.select("Customer_Type","City","Region","Bank_Name").distinct().show(30,truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## step 4.1 Check for extra spaces and empty strings

# COMMAND ----------

# cols = ["Customer_Type","City","Region","Bank_Name"]
# customer_clean.select(
#     [f.count(f.when(f.col(c)!= f.trim(c),1)).alias(f"{c}_ES") for c in cols]
#     +
#     [f.count(f.when(f.col(c)=="",1)).alias(f"{c}_Empty") for c in cols]
# ).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4.2: Create customer_clean

# COMMAND ----------

silver_customer_df = (
    customer_clean.withColumns({
        "Customer_ID": f.col("Customer_ID"),
        "Age": f.col("Age"),
        "Customer_Type": f.initcap(f.trim(f.regexp_replace(f.col("Customer_Type"),"\\s+"," "))),
        "City": f.initcap(f.trim(f.regexp_replace(f.col("City"),"\\s+"," "))),
        "Region": f.initcap(f.trim(f.regexp_replace(f.col("Region"),"\\s+"," "))),
        "Bank_Name": f.upper(f.trim(f.regexp_replace(f.col("Bank_Name"),"\\s+"," "))),
        "Branch_ID": f.col("Branch_ID")
    })
    .drop("ingestion_time","source_file")
)

# silver_customer_df.show(truncate=False)
# print(silver_customer_df.count())
# silver_customer_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 Transcation Table String Standardization

# COMMAND ----------

# transaction.show(5,truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Strp 5.1 check extra spaces

# COMMAND ----------

# cols = ['Account_Type','Investment_Type']
# transaction.select(
#     [ f.count(f.when(f.col(c)!=f.trim(f.col(c)),1)).alias(f"{c}_ES") for c in cols]
#     +
#     [f.count(f.when(f.trim(f.col(c))=="",1)).alias(f"{c}_empty") for c in cols]
# ).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5.2: Create transaction_clean

# COMMAND ----------

silver_transaction_df = (
    transaction.withColumns({
        "Transaction_ID": f.col("Transaction_ID"),
        "Customer_ID": f.col("Customer_ID"),
        "Account_Type": f.initcap(f.trim(f.regexp_replace(f.col("Account_Type"), "\\s+", " "))),
        "Total_Balance": f.col("Total_Balance"),
        "Transaction_Amount": f.col("Transaction_Amount"),
        "Investment_Amount": f.col("Investment_Amount"),
        "Investment_Type": f.initcap(f.trim(f.regexp_replace(f.col("Investment_Type"), "\\s+", " "))),
        "Transaction_Date": f.to_date(f.col("Transaction_Date"),"M/d/yyyy")
    })
    .drop("ingestion_time","source_file")
)

# silver_transaction_df.show(5,truncate=False)
# print(silver_transaction_df.count())
# silver_transaction_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5.3: Check_Transaction_Date is null

# COMMAND ----------

silver_transaction_df.filter(f.col("Transaction_Date").isNull()).count()

# COMMAND ----------

silver_transaction_df.groupBy(f.year("Transaction_Date").alias("Year")).count().show()
# print(silver_transaction_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save all table as Delta

# COMMAND ----------

silver_bank_df.write.mode("overwrite").format("delta").saveAsTable("banking_project.silver.bank")

# COMMAND ----------

silver_customer_df.write.mode("overwrite").format("delta").saveAsTable("banking_project.silver.customer")


# COMMAND ----------

silver_transaction_df.write.mode("overwrite").format("delta").saveAsTable("banking_project.silver.transaction")

# COMMAND ----------


b = spark.read.table("banking_project.silver.bank")
c = spark.read.table("banking_project.silver.customer")
t = spark.read.table("banking_project.silver.transaction")

# print("Bank")
# print(b.count())

# print("Customer")
# print(c.count())

# print("transaction")
# print(t.count())

