# 🏦 Banking Analytics — End-to-End Data Engineering & Analytics

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![SQL](https://img.shields.io/badge/Spark_SQL-00758F)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811)
![Status](https://img.shields.io/badge/Status-Completed-success)

## 📌 Project Overview

An end-to-end Banking Analytics project built using Databricks, PySpark, Spark SQL, Delta Lake, and Power BI.

The project demonstrates a complete data engineering and analytics workflow, starting from raw CSV ingestion and progressing through data cleaning, transformation, dimensional modeling, data quality validation, business analytics, and interactive dashboard development.

The solution follows the Medallion Architecture (Bronze, Silver, and Gold) to transform raw banking data into business-ready analytical datasets.

## 🎯 Business Objectives

- Monitor overall banking performance through business KPIs.
- Analyze customer demographics and engagement.
- Identify transaction patterns and trends.
- Evaluate account and investment performance.
- Compare regional and branch-level performance.
- Deliver actionable business insights through interactive dashboards.

## 🛠️ Tools & Technologies

| Technology | Purpose |
|---|---|
| Python | Programming and data processing |
| PySpark | Data transformation and analytics |
| Spark SQL | Business queries and analytical processing |
| Databricks | Data engineering and analytics platform |
| Unity Catalog | Catalog, schema, and table organization |
| Delta Lake | Reliable data storage |
| Power BI | Interactive reporting and visualization |
| DAX | Business measures and KPIs |
| GitHub | Version control and project documentation |

## 🏗️ Project Architecture

![Project Architecture](architecture/banking_project_architecture.png)

### Data Pipeline

Raw CSV Files → Bronze Layer → Silver Layer → Gold Layer → Power BI → Business Insights

## 📂 Dataset Description

The project processes three source datasets containing a total of 21,000 records.

| Dataset | Records | Description |
|---|---:|---|
| bank_data.csv | 1,000 | Branch details and financial information |
| customer_data.csv | 10,000 | Customer demographics and banking information |
| transaction_data.csv | 10,000 | Transaction, account, and investment details |
| **Total** | **21,000** | **Source records** |

Transaction period: March 21, 2022 – March 20, 2025.

## 🥉 Bronze Layer — Raw Data Ingestion

- Created catalog, schemas, and storage volume using Unity Catalog.
- Ingested three CSV datasets.
- Applied explicit schemas.
- Added ingestion timestamps and source file metadata.
- Stored raw datasets as Delta tables.

Bronze tables:

- banking_project.bronze.bank_data
- banking_project.bronze.customer_data
- banking_project.bronze.transaction_data

## 🥈 Silver Layer — Data Cleaning & Transformation

- Performed missing value analysis.
- Applied median imputation for missing customer ages.
- Replaced missing categorical values with Unknown.
- Standardized text and categorical fields.
- Converted transaction dates into date format.
- Included duplicate and referential integrity checks.
- Preserved and documented missing revenue values.
- Stored cleaned datasets as Delta tables.

Silver tables:

- banking_project.silver.bank
- banking_project.silver.customer
- banking_project.silver.transaction

## 🥇 Gold Layer — Dimensional Modeling & Analytics

Designed a Star Schema to support efficient analytical queries and Power BI reporting.

| Table | Type | Records |
|---|---|---:|
| dim_customer | Dimension | 10,000 |
| dim_bank | Dimension | 1,000 |
| dim_date | Dimension | 1,096 |
| fact_transactions | Fact | 10,000 |

### Star Schema

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_TRANSACTIONS : customer_id
    DIM_BANK ||--o{ FACT_TRANSACTIONS : branch_id
    DIM_DATE ||--o{ FACT_TRANSACTIONS : date_id

    DIM_CUSTOMER {
        long Customer_ID PK
        double Age
        string Customer_Type
        string City
        string Region
        string Bank_Name
        int Branch_ID
    }

    DIM_BANK {
        int Branch_ID PK
        string City
        string Region
        decimal Firm_Revenue
        decimal Expenses
        decimal Profit_Margin
    }

    DIM_DATE {
        int Date_ID PK
        date Date
        int Year
        int Quarter
        int Month
        string Month_Name
        string Day_Name
        boolean Is_Weekend
    }

    FACT_TRANSACTIONS {
        long transaction_id PK
        long customer_id FK
        int branch_id FK
        int date_id FK
        string account_type
        string investment_type
        decimal total_balance
        decimal transaction_amount
        decimal investment_amount
    }
```

The diagram represents logical primary and foreign keys.

### Business Analytics

Business analysis was implemented using both PySpark DataFrame API and Spark SQL.

- Banking KPI analysis
- Monthly transaction trends
- Month-over-Month growth
- Customer segmentation
- Account type analysis
- Investment type analysis
- Branch and regional performance
- Customer ranking using window functions
- Yearly and quarterly trends
- Transaction frequency analysis
- Transaction amount distribution

## 🛡️ Data Quality & Validation

The project includes the following validation checks:

| Validation | Documented Result |
|---|---|
| Gold table row counts | Passed |
| Primary key duplicate checks | Passed |
| Primary key NULL checks | Passed |
| Foreign key validation | Passed |
| Silver vs Gold transaction reconciliation | Passed |
| Transaction amount reconciliation | Passed |
| Investment amount reconciliation | Passed |
| Bank dimension reconciliation | Passed |
| Customer dimension reconciliation | Passed |
| Revenue NULL validation | 50 documented exceptions |

Validation results are documented in the Gold analytics notebook.

## 📊 Key Performance Indicators

| KPI | Value |
|---|---:|
| Total Registered Customers | 10,000 |
| Active Customers | 6,335 |
| Active Customer Percentage | 63.35% |
| Total Transactions | 10,000 |
| Total Transaction Amount | 25.43M |
| Average Transaction Amount | 2.54K |
| Total Investment Amount | 255.50M |
| Total Bank Branches | 1,000 |
| Recorded Firm Revenue | 488.37M |
| Total Expenses | 265.33M |

Financial values are displayed in the dataset's monetary units.

## 📈 Power BI Dashboard

The Power BI report consists of five interactive dashboard pages connected to the Gold layer.

### 1. Executive Overview

Provides a consolidated view of banking KPIs, monthly transaction trends, investment distribution, regional performance, and account type analysis.

![Executive Overview](screenshots/01_executive_overview.png)

### 2. Customer Analytics

Analyzes registered and active customers, customer types, age groups, geographical distribution, and customer engagement.

![Customer Analytics](screenshots/02_customer_analytics.png)

### 3. Transaction Analytics

Analyzes transaction volumes, transaction amounts, monthly trends, account types, and weekday versus weekend activity.

![Transaction Analytics](screenshots/03_transaction_analytics.png)

### 4. Investment Analytics

Provides insights into investment amounts, investor counts, investment categories, customer segments, and regional investment performance.

![Investment Analytics](screenshots/04_investment_analytics.png)

### 5. Branch Performance

Compares branch revenue, expenses, reported profit estimates, regional performance, and top-performing branches.

![Branch Performance](screenshots/05_branch_performance.png)

### Dashboard Features

- Interactive slicers
- Dynamic DAX measures
- KPI cards
- Page navigation
- Reset filter functionality
- Star Schema relationships
- Consistent dashboard design
- Cross-filtering and interactive visuals

## 💡 Key Business Insights

1. Customer Engagement

   63.35% of registered customers recorded transactions, while 3,665 customers had no recorded transactions during the dataset period.

2. Customer Segmentation

   Senior customers represented the largest customer age group.

3. Account Performance

   Savings accounts generated the highest total transaction amount, approximately 8.55M.

4. Investment Performance

   Recurring Deposits contributed the highest total investment amount, approximately 86.00M.

5. Regional Performance

   The East region generated the highest transaction and investment amounts.

6. Customer Data Quality

   500 customer records had missing city information, which was categorized as Unknown.

7. Transaction Activity

   Weekdays accounted for 7,189 transactions, while weekends accounted for 2,811 transactions.

8. Customer Type Performance

   Employee customers contributed the highest total transaction amount, approximately 8.31M.

## 📁 Repository Structure

```text
banking-analytics-end-to-end/
│
├── architecture/
│   └── banking_project_architecture.png
│
├── data/
│   ├── bank_data.csv
│   ├── customer_data.csv
│   └── transaction_data.csv
│
├── notebooks/
│   ├── 00_environment_setup.py
│   ├── 01_bronze_data_ingestion.py
│   ├── 02_silver_data_transformation.py
│   ├── 03_gold_dimensional_modeling.py
│   └── 04_gold_business_analytics.py
│
├── powerbi/
│   └── Banking_Analytics_Dashboard.pbix
│
├── screenshots/
│   ├── 01_executive_overview.png
│   ├── 02_customer_analytics.png
│   ├── 03_transaction_analytics.png
│   ├── 04_investment_analytics.png
│   └── 05_branch_performance.png
│
├── .gitignore
└── README.md
```

## 🚀 How to Run the Project

### Prerequisites

- Databricks workspace
- Unity Catalog access
- Python and PySpark environment
- Power BI Desktop

### Execution Steps

1. Clone the repository.

```bash
git clone https://github.com/Dirghayu09/banking-analytics-end-to-end.git
```

2. Import the notebooks into Databricks.

3. Execute the environment setup notebook.

4. Upload the source CSV files to:

```text
/Volumes/banking_project/bronze/raw_data/
```

5. Execute the notebooks in the following order:

```text
00_environment_setup
01_bronze_data_ingestion
02_silver_data_transformation
03_gold_dimensional_modeling
04_gold_business_analytics
```

6. Review the data quality and reconciliation results.

7. Open the Power BI dashboard file.

8. Configure the Databricks connection using your own workspace details and authorized credentials.

9. Refresh the data and explore the interactive dashboards.

## ⚠️ Known Limitations

- The project uses batch processing rather than real-time streaming.
- The date dimension is configured for the current dataset period.
- The first and last calendar months contain partial-month data.
- Fifty branch revenue values are missing. Revenue, profit, and margin results should therefore be interpreted with caution.
- Branch financial data does not contain a reporting date.
- Some analytics use inner joins and represent active customers or branches rather than the entire registered population.
- Month-over-Month calculations require consistent handling of unavailable growth and zero denominators.
- Transaction frequency labels and decimal amount category boundaries can be refined.
- Pipeline validation checks are primarily inspection-based rather than automated failure conditions.

## 🔮 Future Enhancements

- Incremental data ingestion
- Automated Databricks workflows
- Delta MERGE operations
- Slowly Changing Dimensions
- Automated data quality rules
- CI/CD pipeline integration
- Customer churn prediction
- Transaction anomaly detection

## 👨‍💻 Author

**Dirghayu Parmar**

Aspiring Data Engineer & Data Scientist

Technical Skills:

Python | SQL | PySpark | Databricks | Delta Lake | Power BI | Pandas

GitHub: [Dirghayu09](https://github.com/Dirghayu09)

---

⭐ If you find this project useful, consider giving the repository a star.
