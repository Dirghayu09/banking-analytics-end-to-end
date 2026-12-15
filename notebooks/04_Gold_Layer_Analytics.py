# Databricks notebook source
# MAGIC %md
# MAGIC # KPI analysis

# COMMAND ----------

from pyspark.sql import functions as f
dim_customer = spark.read.table("banking_project.gold.dim_customer")
dim_date = spark.read.table("banking_project.gold.dim_date")
dim_bank = spark.read.table("banking_project.gold.dim_bank")
fact_transactions = spark.read.table("banking_project.gold.fact_transactions")

for i in [dim_customer, dim_date, dim_bank, fact_transactions]:
    i.show(2)


# COMMAND ----------

# MAGIC %md
# MAGIC ### 1 : KPI

# COMMAND ----------

banking_kpi_analysis = fact_transactions.agg(
    f.countDistinct("Transaction_ID").alias("total_transactions"),
    f.countDistinct("branch_id").alias("active_branches"),
    f.sum("transaction_amount").alias("total_transaction_amount"),
    f.avg("transaction_amount").alias("avg_transaction_amount"),
    f.sum("investment_amount").alias("total_investment_amount"),
).first()

unique_customers = dim_customer.select("Customer_ID").distinct().count()

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC     count(1) as total_transactions,
# MAGIC     count(distinct branch_id) as active_branches,
# MAGIC     sum(transaction_amount) as total_transaction_amount,
# MAGIC     avg(transaction_amount) as avg_transaction_amount,
# MAGIC     sum(investment_amount) as total_investment_amount
# MAGIC from banking_project.gold.fact_transactions
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct customer_id) from banking_project.gold.dim_customer

# COMMAND ----------

# MAGIC %md
# MAGIC ### Challenge

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     (
# MAGIC         (SELECT COUNT(DISTINCT Customer_ID) FROM banking_project.gold.fact_transactions) * 100.0
# MAGIC         /
# MAGIC         (SELECT COUNT(DISTINCT Customer_ID) FROM banking_project.gold.dim_customer)
# MAGIC     ) AS active_customer_percentage;

# COMMAND ----------

ac = fact_transactions.agg(f.countDistinct("customer_id").alias("AC")).first()["AC"]
tc = dim_customer.agg(f.countDistinct("Customer_ID").alias("TC")).first()["TC"]

res = (ac*100.0) /tc
res

# COMMAND ----------

# MAGIC %md
# MAGIC # 2 Transaction analysis

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.1 Monthly Transaction Amount.

# COMMAND ----------

# MAGIC %sql
# MAGIC select d.Year_Month,sum(t.transaction_amount) as Total_Transaction_Amount from banking_project.gold.dim_date as d 
# MAGIC     inner join banking_project.gold.fact_transactions as t 
# MAGIC     on d.Date_ID = t.date_id
# MAGIC     group by d.Year_Month order by Total_Transaction_Amount desc

# COMMAND ----------

monthly_transaction_analysis = (

    dim_date.alias("d")
    .join(
        fact_transactions.alias("t"),
        on = f.col("d.date_id") == f.col("t.date_id"),
        how="inner"
    ).groupBy("d.year_month").agg(f.sum("t.transaction_amount").alias("total_transaction_amount"))
    .orderBy(f.col("total_transaction_amount").desc())
)
monthly_transaction_analysis.show()



# COMMAND ----------

# MAGIC %md
# MAGIC #### 2.2 Month-over-Month growth

# COMMAND ----------

# MAGIC %sql
# MAGIC  with ct as (select
# MAGIC             d.Year_Month,
# MAGIC             sum(t.transaction_amount) as Current_Month_Amount,
# MAGIC             lag(sum(t.transaction_amount)) over(order by d.Year_Month) as Previous_Month_Amount
# MAGIC             from banking_project.gold.dim_date as d
# MAGIC             inner join banking_project.gold.fact_transactions as t
# MAGIC             on d.Date_ID = t.date_id
# MAGIC             group by d.Year_Month
# MAGIC         )
# MAGIC
# MAGIC select year_month,current_month_amount,previous_month_amount,
# MAGIC nullif(round((current_month_amount - previous_month_amount) *100.0 / previous_month_amount,2),0) as MoM
# MAGIC from ct

# COMMAND ----------


monthly_transaction_analysis = (
    dim_date.alias("d")
    .join(
        fact_transactions.alias("t"),
        on = f.col("d.date_id") == f.col("t.date_id"),
        how="inner"
    )
).groupBy("d.year_month").agg(f.sum("t.transaction_amount").alias("total_transaction_amount")).orderBy(f.col("year_month"))

monthly_transaction_analysis.show()




# COMMAND ----------

from pyspark.sql.window import Window

monthly_growth_analysis = monthly_transaction_analysis.withColumn(
                "Previous_Month_Transaction_Amount",
                f.lag(f.col("total_transaction_amount")).over(Window.orderBy("year_month"))
               )
monthly_growth_analysis.withColumn("MOM",
                f.coalesce(
                    f.round(
                        ( f.col("total_transaction_amount").alias("Current_Month_Transaction_Amount") - f.col("Previous_Month_Transaction_Amount"))
                        / f.col("Previous_Month_Transaction_Amount")* 100,
                    2)
                    ,f.lit(0)
                )
            ).show()

# COMMAND ----------

# MAGIC %md
# MAGIC # 3: Customer Segmentation by Customer Type

# COMMAND ----------

# MAGIC %sql
# MAGIC select
# MAGIC c.Customer_Type,
# MAGIC count(distinct t.Customer_ID) as Total_Customers,
# MAGIC count(distinct t.transaction_id) as Total_Transactions,
# MAGIC sum(t.transaction_amount) as Total_Transaction_Amount,
# MAGIC avg(t.transaction_amount) as Average_Transaction_Amount
# MAGIC from banking_project.gold.dim_customer c 
# MAGIC inner join banking_project.gold.fact_transactions t  on c.Customer_ID = t.customer_id
# MAGIC group by c.Customer_Type order by Total_Transaction_Amount desc
# MAGIC

# COMMAND ----------

customer_type_analysis = (
     dim_customer.alias("c")
     .join(
         fact_transactions.alias("t"),on = f.col("c.customer_id") == f.col("t.customer_id"),how="inner"
     ).select("t.Customer_ID","c.Customer_Type","t.transaction_amount","t.transaction_id")
).groupBy("customer_type").agg(
    f.countDistinct("customer_id").alias("Total_Customers"),
    f.countDistinct("transaction_id").alias("Total_Transactions"),
    f.sum("transaction_amount").alias("Total_Transaction_Amount"),
    f.round(f.avg("transaction_amount"),2).alias("Average_Transaction_Amount")
).orderBy(f.col("Total_Transaction_Amount").desc())

customer_type_analysis.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4: Transaction Analysis by Account Type

# COMMAND ----------

# MAGIC %sql
# MAGIC select
# MAGIC  account_type, 
# MAGIC  count(distinct transaction_id) as Total_Transactions,
# MAGIC  sum(transaction_amount) as Total_Transaction_Amount,
# MAGIC  avg(transaction_amount) as Average_Transaction_Amount,
# MAGIC  sum(investment_amount) as Total_Investment_Amount
# MAGIC  from banking_project.gold.fact_transactions
# MAGIC  group by account_type order by Total_Transaction_Amount desc

# COMMAND ----------

account_type_analysis = (
    fact_transactions
    .groupBy("account_type").agg(
        f.countDistinct("transaction_id").alias("Total_Transactions"),
        f.sum("transaction_amount").alias("Total_Transaction_Amount"),
        f.round(f.avg("transaction_amount"),2).alias("Average_Transaction_Amount"),
        f.sum("investment_amount").alias("Total_Investment_Amount"),
    ).orderBy(f.col("Total_Transaction_Amount").desc())
)

account_type_analysis.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5: Investment Type Analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select investment_type,
# MAGIC count(distinct transaction_id) as Total_Transactions,
# MAGIC sum(investment_amount) as Total_Investment_Amount,
# MAGIC avg(investment_amount) as Average_Investment_Amount,
# MAGIC sum(transaction_amount) as Total_Transaction_Amount
# MAGIC from banking_project.gold.fact_transactions
# MAGIC group by investment_type
# MAGIC order by Total_Investment_Amount desc

# COMMAND ----------

investment_type_analysis = (
    fact_transactions
    .groupBy("investment_type")
    .agg(
        f.countDistinct("transaction_id").alias("Total_Transactions"),
        f.sum("investment_amount").alias("Total_Investment_Amount"),
        f.round(f.avg("investment_amount"),2).alias("Average_Investment_Amount"),
        f.sum("transaction_amount").alias("Total_Transaction_Amount")
    )
    .orderBy(f.col("Total_Investment_Amount").desc())
)

investment_type_analysis.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6: Bank Performance Analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC with Branch_Financial as (select
# MAGIC         b.Branch_ID,b.City,b.Region,
# MAGIC         b.Firm_Revenue as Total_Firm_Revenue,
# MAGIC         b.Expenses as Total_Expenses,
# MAGIC         b.Profit_Margin as Average_Profit_Margin
# MAGIC         from banking_project.gold.dim_bank b
# MAGIC ),
# MAGIC
# MAGIC Branch_Transactions as (
# MAGIC     select t.branch_id,
# MAGIC         count(distinct t.transaction_id) as Total_Transactions,
# MAGIC         sum(t.transaction_amount) as Total_Transaction_Amount
# MAGIC      from banking_project.gold.fact_transactions t
# MAGIC      group by t.branch_id
# MAGIC )
# MAGIC
# MAGIC select 
# MAGIC     b.Branch_ID,
# MAGIC     b.City,
# MAGIC     b.Region,
# MAGIC     b.Total_Firm_Revenue,
# MAGIC     b.Total_Expenses,
# MAGIC     b.Average_Profit_Margin,
# MAGIC     bt.Total_Transactions,
# MAGIC     bt.Total_Transaction_Amount
# MAGIC  from branch_financial b inner join branch_transactions bt on bt.branch_id = b.branch_id
# MAGIC
# MAGIC

# COMMAND ----------

check_1 = (
    fact_transactions
    .groupBy("Branch_ID")
    .agg(
        f.countDistinct("Transaction_ID").alias("Total_Transactions"),
        f.sum("Transaction_Amount").alias("Total_Transaction_Amount")
    )
)

check_1.filter(f.col("Branch_ID")==1375).show()

# COMMAND ----------

Bank_Performance_Analysis = dim_bank.alias("b").join(check_1.alias("t"),on=f.col("b.branch_id")==f.col("t.branch_id"),how="inner")
Bank_Performance_Analysis.select("b.Branch_ID","City","Region","Firm_Revenue","Expenses","Profit_Margin","Total_Transactions","Total_Transaction_Amount").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 Business Insights & Findings

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.1 Top 10 Performing Bank Branches.

# COMMAND ----------

# MAGIC %sql
# MAGIC select  b.Branch_ID,b.city,b.region,
# MAGIC sum(t.transaction_amount) as Total_Transaction_Amount
# MAGIC  from banking_project.gold.dim_bank b 
# MAGIC     inner join banking_project.gold.fact_transactions t on t.branch_id = b.Branch_ID
# MAGIC     group by b.Branch_ID,b.city,b.region
# MAGIC     order by Total_Transaction_Amount desc limit 10 
# MAGIC

# COMMAND ----------

top_10_branch_analysis = (
    dim_bank.alias("b")
    .join(fact_transactions.alias("t"), on=f.col("b.branch_id")==f.col("t.branch_id"),how="inner"
    ).groupBy(["b.branch_id","b.city","b.region"]).agg(f.sum("t.transaction_amount").alias("Total_Transaction_Amount"))
    .orderBy(f.col("Total_Transaction_Amount").desc()).limit(10)
)
top_10_branch_analysis.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.2 Top 10 Customers

# COMMAND ----------

# MAGIC %sql
# MAGIC select c.Customer_ID,c.Customer_Type,sum(t.transaction_amount) as Total_Transaction_Amount 
# MAGIC from banking_project.gold.dim_customer c inner join banking_project.gold.fact_transactions t
# MAGIC on t.customer_id = c.customer_id
# MAGIC group by c.customer_id,c.Customer_Type
# MAGIC order by Total_Transaction_Amount desc limit 10

# COMMAND ----------

top_10_customer_analysis = (
    dim_customer.alias("c")
    .join(fact_transactions.alias("t"), on=f.col("c.customer_id")==f.col("t.customer_id"),how="inner")
    .groupBy(["c.customer_id","Customer_Type"]).agg(f.sum("t.transaction_amount").alias("Total_Transaction_Amount"))
    .orderBy(f.col("Total_Transaction_Amount").desc()).limit(10)
)

top_10_customer_analysis.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.3 customer_age_group_analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC with age_group as (
# MAGIC     select c.customer_id,c.age,
# MAGIC     case
# MAGIC         when c.age>50 then 'Senior'
# MAGIC         when c.age>=36 and c.age<=50 then 'Middle_Aged'
# MAGIC         when c.age>=26 and c.age<=35 then 'Adults'
# MAGIC         else 'Young_Adults'
# MAGIC     end as Age_Range
# MAGIC     from banking_project.gold.dim_customer c
# MAGIC )
# MAGIC select a.age_range,
# MAGIC count(distinct t.customer_id) as Total_Customer,
# MAGIC count(distinct t.transaction_id) as Total_Transactions,
# MAGIC sum(t.transaction_amount) as Total_Transaction_Amount,
# MAGIC round(avg(t.transaction_amount),2) as Average_Transaction_Amount 
# MAGIC from age_group a inner join banking_project.gold.fact_transactions t
# MAGIC on t.customer_id = a.customer_id
# MAGIC group by a.age_range 
# MAGIC order by Total_Transaction_Amount desc
# MAGIC

# COMMAND ----------

age_group = (
    dim_customer.withColumn(
        "Age_Group",
            f.when(f.col("Age")>50, "Senior")
            .when(f.col("Age").between(36,50),"Middle_Aged" )
            .when(f.col("Age").between(26,35),"Adults")
            .otherwise("Young_Adults")
        ).select("Customer_ID","Age","Age_Group")
)
# age_group.show()

customer_age_group_analysis = (
    age_group.alias("a")
    .join(fact_transactions.alias("t"),on=f.col("t.customer_id")==f.col("a.customer_id"),how="inner")
    .groupBy("a.Age_Group").agg(
        f.countDistinct("t.customer_id").alias("Total_Customers"),
        f.countDistinct("t.transaction_id").alias("Total_Transactions"),
        f.sum("t.transaction_amount").alias("Total_Transaction_Amount"),
        f.round(f.avg("t.transaction_amount"),2).alias("Average_Transaction_Amount")
    )
    .orderBy(f.col("Total_Transaction_Amount").desc())
)
customer_age_group_analysis.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.4 Customer Analysis by Region & City

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select c.Region,c.City,
# MAGIC count(distinct t.customer_id) as Total_Customers,
# MAGIC count(distinct t.transaction_id) as Total_Transactions,
# MAGIC sum(t.transaction_amount) as Total_Transaction_Amount,
# MAGIC round(avg(t.transaction_amount),2) as Average_Transaction_Amount
# MAGIC from banking_project.gold.dim_customer c inner join banking_project.gold.fact_transactions t
# MAGIC on t.customer_id = c.customer_id
# MAGIC group by c.Region,c.City
# MAGIC order by Total_Transaction_Amount desc
# MAGIC

# COMMAND ----------

customer_analysis_by_region_city = (
    dim_customer.alias("c")
    .join(
        fact_transactions.alias("t"), on = f.col("t.customer_id") == f.col("c.customer_id"), how="inner"
    ).groupBy(["c.Region","c.City"]).agg(
        f.countDistinct("t.customer_id").alias("Total_Customers"),
        f.countDistinct("t.transaction_id").alias("Total_Transactions"),
        f.sum("t.transaction_amount").alias("Total_Transaction_Amount"),
        f.round(f.avg("t.transaction_amount"),2).alias("Average_Transaction_Amount")
    ).orderBy(f.col("Total_Transaction_Amount").desc())
)
customer_analysis_by_region_city.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.5 Customer Ranking

# COMMAND ----------

# MAGIC %sql
# MAGIC with ct as (
# MAGIC         select c.Customer_ID,c.Customer_Type,
# MAGIC         sum(t.transaction_amount) as Total_Transaction_Amount,
# MAGIC         dense_rank() over(partition by c.Customer_Type order by sum(t.transaction_amount) desc) as Customer_Rank 
# MAGIC         from banking_project.gold.dim_customer c 
# MAGIC         inner join banking_project.gold.fact_transactions t 
# MAGIC         on c.Customer_ID = t.customer_id
# MAGIC         group by c.Customer_ID,c.Customer_Type
# MAGIC     )
# MAGIC select * from ct where Customer_Rank<=3
# MAGIC

# COMMAND ----------

from pyspark.sql.window import Window
customer_ranking = (
    dim_customer.alias("c")
    .join(fact_transactions.alias("t"), on=f.col("c.customer_id") == f.col("t.customer_id"),how="inner")
    .groupBy("c.Customer_ID","c.Customer_Type").agg(f.sum("t.transaction_amount").alias("Total_Transaction_Amount"))
    .withColumn(
        "Customer_Rank",f.dense_rank().over(Window.partitionBy("Customer_Type").orderBy(f.col("Total_Transaction_Amount").desc()))
    ).filter(f.col("Customer_Rank")<=3)
)
customer_ranking.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12: Branch + Region Performance Analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC with ct as (
# MAGIC     select branch_id,
# MAGIC     count(distinct transaction_id) as Total_Transactions,
# MAGIC     sum(transaction_amount) as Total_Transaction_Amount
# MAGIC     from banking_project.gold.fact_transactions
# MAGIC     group by branch_id order by Total_Transaction_Amount desc
# MAGIC )
# MAGIC
# MAGIC
# MAGIC select b.region,
# MAGIC     count(distinct b.branch_id) as Total_Branches,
# MAGIC     sum(ct.Total_Transactions) AS Total_Transactions,
# MAGIC     sum(ct.Total_Transaction_Amount) as Total_Transaction_Amount,
# MAGIC     sum(b.firm_revenue) as Total_Firm_Revenue,
# MAGIC     sum(b.expenses) as Total_Expenses,
# MAGIC     ROUND(AVG(b.Profit_Margin), 2) AS Average_Profit_Margin
# MAGIC
# MAGIC from ct 
# MAGIC inner join banking_project.gold.dim_bank b
# MAGIC on ct.branch_id = b.branch_id
# MAGIC group by b.region order by Total_Transaction_Amount desc

# COMMAND ----------

branch_transaction_summary = (
    fact_transactions
    .groupBy("branch_id").agg(
        f.countDistinct("transaction_id").alias("Total_Transactions"),
        f.sum("transaction_amount").alias("Total_Transaction_Amount")
    ).orderBy(f.col("Total_Transaction_Amount").desc())
)

branch_region_analysis = (
    dim_bank.alias("b")
    .join(branch_transaction_summary.alias("ts"), on=f.col("b.branch_id")==f.col("ts.branch_id"),how="inner" )
    .groupBy("b.Region").agg(
        f.countDistinct("b.branch_id").alias("Total_Branches"),
        f.sum("ts.Total_Transactions").alias("Total_Transactions"),
        f.sum("ts.Total_Transaction_Amount").alias("Total_Transaction_Amount"),
        f.sum("b.firm_revenue").alias("Total_Firm_Revenue"),
        f.sum("b.Expenses").alias("Total_Expenses"),
        f.round(f.avg("b.Profit_Margin"), 2).alias("Average_Profit_Margin")
    ).orderBy(f.col("Total_Transaction_Amount").desc())
)

branch_region_analysis.show()


# COMMAND ----------

dim_bank.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 13 Yearly + Quarterly Transaction Trends

# COMMAND ----------

# MAGIC %sql
# MAGIC select d.Year,d.Quarter,
# MAGIC count(distinct t.transaction_id) as Total_Transactions,
# MAGIC sum(t.transaction_amount) as Total_Transaction_Amount,
# MAGIC round(avg(t.transaction_amount),2) as Average_Transaction_Amount
# MAGIC from banking_project.gold.dim_date d inner join banking_project.gold.fact_transactions t
# MAGIC on d.Date_ID = t.date_id
# MAGIC group by d.Year,d.Quarter
# MAGIC order by d.Year,d.Quarter

# COMMAND ----------

yearly_quarterly_transaction_analysis = (
    dim_date.alias("d")
    .join(fact_transactions.alias("t"), on = f.col("d.date_id") == f.col("t.date_id"), how="inner")
    .groupBy(["d.year","d.quarter"]).agg(
        f.countDistinct("t.transaction_id").alias("Total_Transactions"),
        f.sum("t.transaction_amount").alias("Total_Transaction_Amount"),
        f.round(f.avg("t.transaction_amount"),2).alias("Average_Transaction_Amount")
    )
    .orderBy(f.col("d.Year"),f.col("d.Quarter"))
)

yearly_quarterly_transaction_analysis.show()


# COMMAND ----------

# MAGIC %md
# MAGIC # Final Validation — Step 1: Gold table row counts

# COMMAND ----------

gold_tables = {
    "dim_bank": dim_bank,
    "dim_customer": dim_customer,
    "dim_date": dim_date,
    "fact_transactions": fact_transactions
}
for tbl,df in gold_tables.items():
    print(f"{tbl}:{df.count()} ")

# COMMAND ----------

# MAGIC %md
# MAGIC # Step 2 — Primary key validation

# COMMAND ----------

def pk_check(df,pk):
    return df.groupBy(pk).count().filter(f.col("count")>1)

print("Dim_Bank")
pk_check(dim_bank,"branch_id").show()

print("Dim_Customer")
pk_check(dim_customer,"customer_id").show()

print("Dim_Date")
pk_check(dim_date,"date_id").show()

print("Fact_Transactions")
pk_check(fact_transactions,"transaction_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC # Step 3 — NULL Primary Key validation

# COMMAND ----------

def null_check(df,pk):
    return df.filter(f.col(pk).isNull()).count()

print("Dim_Bank: ",null_check(dim_bank,"branch_id"))
print("Dim_Customer: ",null_check(dim_customer,"customer_id"))
print("Dim_Date: ",null_check(dim_date,"date_id"))
print("Fact_Transactions: ",null_check(fact_transactions,"transaction_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC # Step 4 — Foreign Key Validation

# COMMAND ----------

def fk_validation(child_df,parent_df,child_key,parent_key):
    return child_df.join(parent_df,on=child_df[child_key]==parent_df[parent_key],how="left_anti").count()

print("invalid Branch counts: ",fk_validation(dim_customer,dim_bank,"branch_id","branch_id"))
print("invalid Customer Counts: ",fk_validation(fact_transactions,dim_customer,"customer_id","customer_id"))
print("invalid Dates Counts: ",fk_validation(fact_transactions,dim_date,"date_id","date_id"))


# COMMAND ----------

# MAGIC %md
# MAGIC # Step 5 — NULL validation across all Gold columns

# COMMAND ----------

def null_validate(df):
    return df.select([f.count(f.when(f.col(c).isNull(),1)).alias(c)for c in df.columns])

print("Bank")
null_validate(dim_bank).show()

print("Customer")
null_validate(dim_customer).show()

print("Date")
null_validate(dim_date).show()

print("Transactions")
null_validate(fact_transactions).show()

# COMMAND ----------

# MAGIC %md
# MAGIC # 6. Silver vs Gold reconciliation

# COMMAND ----------

df= spark.read.table("banking_project.silver.transaction").count()
print("silver transaction counts: ",df)
print("Gold transaction counts: ",fact_transactions.count())

# COMMAND ----------

# MAGIC %md
# MAGIC # 7 Silver vs Gold amount reconciliation

# COMMAND ----------

silver = spark.read.table("banking_project.silver.transaction")

silver_result = (
    silver.agg(
        f.sum("Transaction_Amount").alias("Total_Transaction_Amount"),
        f.sum("Investment_Amount").alias("Total_Investment_Amount"),
        f.countDistinct("Transaction_ID").alias("Total_Transactions")
    )
)


gold_result = (
    fact_transactions.agg(
        f.sum("Transaction_Amount").alias("Total_Transaction_Amount"),
        f.sum("Investment_Amount").alias("Total_Investment_Amount"),
        f.countDistinct("Transaction_ID").alias("Total_Transactions")
    )
)

silver_result.show()
gold_result.show()


# What this proves
    # 1 - No transaction rows were lost in Gold.
    # 2 - Transaction amounts were preserved.
    # 3 - Investment amounts were preserved.
    # 4 - Distinct transaction counts match.


# COMMAND ----------

# MAGIC %md
# MAGIC # 8. Final validation for dim_banks & silver banks and dim_customer & silver_customer

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Bank

# COMMAND ----------

silver_bank = spark.read.table("banking_project.silver.bank")

silver_bank_result = (
    silver_bank.agg(
        f.countDistinct("branch_id").alias("Total_Branches"),
        f.sum("Firm_Revenue").alias("Total_Firm_Revenue"),
        f.sum("Expenses").alias("Total_Expenses"),
        f.round(f.avg("Profit_Margin"),2).alias("Average_Profit_Margin")
    )
)

gold_bank_result = (
    dim_bank.agg(
        f.countDistinct("branch_id").alias("Total_Branches"),
        f.sum("Firm_Revenue").alias("Total_Firm_Revenue"),
        f.sum("Expenses").alias("Total_Expenses"),
        f.round(f.avg("Profit_Margin"),2).alias("Average_Profit_Margin")
    )
)

silver_bank_result.show()
gold_bank_result.show()



# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Customer

# COMMAND ----------

silver_customer = spark.read.table("banking_project.silver.customer")

silver_customer_result = (
    silver_customer.agg(
        f.countDistinct("customer_id").alias("Total_Customers"),
        f.round(f.avg("age"),2).alias("Average_Age"),
        f.countDistinct("customer_type").alias("Total_Customer_Types"),
        f.countDistinct("branch_id").alias("Total_Branches")
    )
)

gold_customer_result = (
    dim_customer.agg(
        f.countDistinct("customer_id").alias("Total_Customers"),
        f.round(f.avg("age"),2).alias("Average_Age"),
        f.countDistinct("customer_type").alias("Total_Customer_Types"),
        f.countDistinct("branch_id").alias("Total_Branches")
    )
)

silver_customer_result.show()
gold_customer_result.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Overall validation progress
# MAGIC Major reconciliation checks passed
# MAGIC 1. Gold row counts — Passed
# MAGIC 2. Primary key duplicates — Passed
# MAGIC 3. Primary key NULLs — Passed
# MAGIC 4. Foreign keys — Passed
# MAGIC 5. Gold column NULLs — 50 documented revenue exceptions
# MAGIC 6. Transaction reconciliation — Passed
# MAGIC 7. Bank reconciliation — Passed
# MAGIC 8. Customer reconciliation — Passed

# COMMAND ----------

# MAGIC %md
# MAGIC # Business Insight 1 — Top-performing branches

# COMMAND ----------

top_10_branch_analysis.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC # Business Insight 2 — Top Customers

# COMMAND ----------

top_10_customer_analysis.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Interview-ready explanation
# MAGIC "I performed customer-level transaction analysis by aggregating transaction amounts for each customer and ranking them in descending order. I identified the top 10 customers and analyzed their customer types to understand which segments were represented most frequently."

# COMMAND ----------

# MAGIC %md
# MAGIC # Business Insight 3 — Customer Type Analysis

# COMMAND ----------

customer_type_analysis.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Interview-ready explanation
# MAGIC "I segmented customers into Employee, Individual, Business and Unknown categories. Employee customers generated the highest transaction amount and transaction volume. This helped identify which customer segment contributes most to overall banking transaction activity.

# COMMAND ----------

# MAGIC %md
# MAGIC # Business Insight 4 — Account Type Analysis

# COMMAND ----------

account_type_analysis.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Interview-ready explanation
# MAGIC "I analyzed transaction and investment performance across Savings, Current and Business accounts. Savings accounts generated the highest transaction value, while Current accounts recorded the highest transaction volume and investment amount."

# COMMAND ----------

# MAGIC %md
# MAGIC # Business Insight 5 — Investment Type Analysis

# COMMAND ----------

investment_type_analysis.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Interview explanation
# MAGIC I analysed investment performance across Recurring Deposits, Mutual Funds, and Fixed Deposits. Recurring Deposits contributed the highest total investment value, while Mutual Funds had the highest average investment amount per transaction. This helped compare investment preferences and contribution across categories.

# COMMAND ----------

# MAGIC %md
# MAGIC # Business Insight 6 — Customer Age Group Analysis

# COMMAND ----------

customer_age_group_analysis.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Interview explanation
# MAGIC I segmented customers into four age groups and compared customer count, transaction volume, total transaction value, and average transaction value. Senior customers contributed the highest overall transaction value, while Young Adults had the highest average transaction amount.

# COMMAND ----------

# MAGIC %md
# MAGIC # Business Insight 7 — Customer Region Analysis

# COMMAND ----------

customer_analysis_by_region_city.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC # Business Insight 8 — highest transaction activity

# COMMAND ----------

# MAGIC %sql
# MAGIC with ct as (select d.Day_Name,d.Day_Of_Week,
# MAGIC count(distinct f.transaction_id) as Total_Transactions,
# MAGIC sum(f.transaction_amount) as Total_Transaction_Amount,
# MAGIC round(avg(f.transaction_amount),2) as Average_Transaction_Amount
# MAGIC from banking_project.gold.dim_date d inner join banking_project.gold.fact_transactions f
# MAGIC on f.date_id = d.date_id
# MAGIC group by d.Day_Name,d.Day_Of_Week
# MAGIC )
# MAGIC
# MAGIC select day_name,total_transactions,total_transaction_amount,average_transaction_amount from ct
# MAGIC order by day_of_week

# COMMAND ----------

transaction_activity = (
    fact_transactions.alias("t")
    .join( dim_date.alias("d"), on=f.col("d.date_id")==f.col("t.date_id"),how="inner")
    .groupBy(["d.day_name","d.day_of_week"]).agg(
        f.countDistinct("t.transaction_id").alias("Total_Transaction"),
        f.sum("t.transaction_amount").alias("Total_Transaction_Amount"),
        f.round(f.avg("t.transaction_amount"),2).alias("Average_Transaction_Amount")
    ).orderBy("d.day_of_week")
    .drop("day_of_week")
)
transaction_activity.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC # Business Insight 9 - Customer Transaction Frequency Analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC with ct as (
# MAGIC     select c.Customer_ID,
# MAGIC     count(distinct t.transaction_id) as total_transactions,
# MAGIC     count(distinct c.customer_id) as Total_Cutomers,
# MAGIC     case 
# MAGIC         when count(distinct t.transaction_id) > 10 then '12 Transaction'
# MAGIC         when count(distinct t.transaction_id) between 6 and 10 then '8 Transaction'
# MAGIC         when count(distinct t.transaction_id) between 2 and 5 then '4 Transaction'
# MAGIC         else '1 Transaction'
# MAGIC     end  as Transaction_Frequency_Group
# MAGIC     from banking_project.gold.dim_customer c inner join 
# MAGIC     banking_project.gold.fact_transactions t on t.customer_id = c.Customer_ID
# MAGIC     group by c.Customer_ID
# MAGIC )
# MAGIC
# MAGIC select transaction_frequency_group as Transaction_Frequency_Group ,count(total_cutomers) as Total_Customers
# MAGIC from ct group by transaction_frequency_group

# COMMAND ----------

customer_transaction_frequency_analysis = (
    dim_customer.alias("c")
    .join(
        fact_transactions.alias("t"),
        on=f.col("t.customer_id") == f.col("c.customer_id"),
        how="inner"
    )
    .groupBy("t.customer_id")
    .agg(
        f.countDistinct("t.transaction_id").alias("transaction_count")
    )
)
customer_transaction_frequency_analysis = customer_transaction_frequency_analysis.withColumn(
    "Transaction_Frequency_Group",
    f.when(f.col("transaction_count")>10,"12 Transaction")
    .when(f.col("transaction_count").between(6,10),"8 Transaction")
    .when(f.col("transaction_count").between(2,5),"4 Transaction")
    .otherwise("1 Transaction")
)

customer_transaction_frequency_analysis.groupBy("Transaction_Frequency_Group").agg(
    f.count("transaction_count").alias("Total_Customers")
).show()


# COMMAND ----------

# MAGIC %md
# MAGIC # Business Insight 10 -Transaction Amount Distribution Analysis

# COMMAND ----------

# MAGIC %sql
# MAGIC with ct as (
# MAGIC     select transaction_id,transaction_amount,
# MAGIC         case 
# MAGIC             when transaction_amount > 5000 then 'Very High Value'
# MAGIC             when transaction_amount between 2501 and 5000 then 'High Value'
# MAGIC             when transaction_amount between 1000 and 2500 then 'Medium Value'
# MAGIC             else 'Low Value'
# MAGIC         end as Category
# MAGIC         from banking_project.gold.fact_transactions t
# MAGIC     )
# MAGIC select category,
# MAGIC count(transaction_id) as Total_Transactions,
# MAGIC sum(transaction_amount) as Total_Transaction_Amount,
# MAGIC round(avg(transaction_amount),2) as Average_Transaction_Amount
# MAGIC from ct group by category
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------


res = fact_transactions.withColumn(
        "transaction_amount_group",
        f.when(f.col("transaction_amount")>5000,"Very High Value")
        .when(f.col("transaction_amount").between(2501,5000),"High Value")
        .when(f.col("transaction_amount").between(1000,2500),"Medium Value")
        .otherwise("Low Value")
    ).select("transaction_id","transaction_amount","transaction_amount_group")

transaction_amount_distribution_analysis = res.groupBy("transaction_amount_group").agg(
    f.countDistinct("transaction_id").alias("Total_Transactions"),
    f.sum("transaction_amount").alias("Total_Transaction_Amount"),
    f.round(f.avg("transaction_amount"),2).alias("Average_Transaction_Amount")
)
transaction_amount_distribution_analysis.show()


# COMMAND ----------

# MAGIC %md
# MAGIC #### Interview explanation
# MAGIC I performed transaction value distribution analysis by classifying transactions into four categories. High Value transactions represented the largest share of transaction activity, while Very High Value transactions were relatively rare but had the highest average transaction amount.