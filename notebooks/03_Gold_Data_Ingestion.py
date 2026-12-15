# Databricks notebook source

bank = spark.read.table("banking_project.silver.bank")
customer = spark.read.table("banking_project.silver.customer")
transaction = spark.read.table("banking_project.silver.transaction")

# COMMAND ----------

# MAGIC %md
# MAGIC ## What is a Star Schema?
# MAGIC
# MAGIC ### A Star Schema is a data modelling technique where:
# MAGIC #### 1 One central Fact Table stores business events and numerical measurements.
# MAGIC #### 2 Multiple Dimension Tables store descriptive information about those events.
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

#We'll work with these tables:

# ===============================================
# Table	                Type	    Purpose
# -----------------------------------------------
# fact_transactions	    Fact	    Transaction amounts and balances
# dim_customer	        Dimension	Customer details
# dim_bank	            Dimension	Bank branch details
# dim_date	            Dimension	Date, month, quarter, year
# ===============================================

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 Build dim_customer

# COMMAND ----------

customer.show(2,truncate=False)
dim_customer = customer.select("Customer_ID","Age","Customer_Type","City","Region","Bank_Name","Branch_ID")
# print("Total Rows: ",dim_customer.count())
# print("Unique Customer:",dim_customer.select("Customer_ID").distinct().count())


# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 Build dim_bank

# COMMAND ----------

bank.show(2,truncate=False)

dim_bank = bank.select("Branch_ID","City","Region","Firm_Revenue","Expenses","Profit_Margin")
# print("Total Rows: ",dim_bank.count())
# print("Unique: ",dim_bank.select("Branch_ID").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 Build dim_date

# COMMAND ----------

from pyspark.sql import functions as  f
transaction.show(2)

# transaction.select(f.min("Transaction_Date").alias("Min_Date"),f.max("Transaction_Date").alias("max_Date")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3.1 – Generate date dimension

# COMMAND ----------

dim_date = (
    spark.range(1)
    .select(
        f.explode(
            f.sequence(
                f.to_date(f.lit("2022-03-21")),
                f.to_date(f.lit("2025-03-20")),
                f.expr("interval 1 day")
            )
        ).alias("Date")
    )
)

# dim_date.show(5,truncate=False)
# print("Total Rows: ",dim_date.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3.2 – Add calendar attributes

# COMMAND ----------

dim_date=dim_date.withColumns({
    "Date_ID": f.date_format("Date","yyyyMMdd").cast("int"),
    "Year": f.year("Date"),
    "Quarter": f.quarter("Date"),
    "Month": f.month("Date"),
    "Month_Name": f.date_format("Date","MMMM"),
    "Day": f.day("Date"),
    "Day_Name": f.date_format("Date","EEEE"),
    "Day_Of_Week":f.dayofweek("Date"),
    "Year_Month": f.date_format("Date","yyyy-MM"),
    "Is_Weekend": f.dayofweek("Date").isin(1,7)
})

# dim_date.show(5,truncate=False)
# dim_date.printSchema()
# print("Total Rows: ",dim_date.count())
# print("Unique Rows: ",dim_date.select("Date_ID").distinct().count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 Make a gold table

# COMMAND ----------

dim_bank.write.mode("overwrite").format("delta").saveAsTable("banking_project.gold.dim_bank")
dim_customer.write.mode("overwrite").format("delta").saveAsTable("banking_project.gold.dim_customer")
dim_date.write.mode("overwrite").format("delta").saveAsTable("banking_project.gold.dim_date")

# COMMAND ----------

# MAGIC %md
# MAGIC One final verification

# COMMAND ----------

# tbl = ['dim_bank','dim_customer','dim_date']

# for t in tbl:
#     df = spark.read.table(f"banking_project.gold.{t}")
#     print(f"{t}: {df.count()} Rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Load tables

# COMMAND ----------

dim_bank = spark.read.table("banking_project.gold.dim_bank")
dim_customer = spark.read.table("banking_project.gold.dim_customer")
dim_date = spark.read.table("banking_project.gold.dim_date")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Create fact_transactions

# COMMAND ----------

# transaction.show(2)

# print(dim_customer.show(2))

# COMMAND ----------

fact_transactions = (
    transaction.alias("t")

    # Join customer to get Branch_ID
    .join(
        dim_customer.alias("c"),
        on = f.col("t.customer_id") == f.col("c.customer_id"),
        how= "inner"
    )

    # Join date dimension to get Date_ID
    .join(
        dim_date.alias("d"),
        on = f.col("t.Transaction_Date") == f.col("d.Date"),
        how = "inner"
    )
    .select(
        "t.transaction_id",
        "c.customer_id",
        "d.date_id",
        "c.branch_id",
        "t.account_type",
        "t.investment_type",
        "t.total_balance",
        "t.transaction_amount",
        "t.investment_amount"
    )
)


# fact_transactions.show(5,truncate=False)
# fact_transactions.printSchema()

# print("Total Rows:", fact_transactions.count())

# print(
#     "Unique Transactions:",
#     fact_transactions.select("transaction_id").distinct().count()
# )

# print(
#     "Duplicate Transactions:",
#     fact_transactions.count() -
#     fact_transactions.select("transaction_id").distinct().count()
# )

# COMMAND ----------

fact_transactions.write.mode("overwrite").format("delta").saveAsTable("banking_project.gold.fact_transactions")