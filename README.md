# Insurance Claims Analytics Pipeline using Azure Databricks

This repository contains an end-to-end **Insurance Claims Analytics** data engineering project built with **Azure Databricks, PySpark, Spark SQL, Delta Lake, and Azure Data Lake Storage**.

The project uses a **Medallion Architecture** to process raw insurance data from Bronze to Silver to Gold layers and generate business KPIs for claim analysis.
<img width="1024" height="559" alt="image" src="https://github.com/user-attachments/assets/aa45cc5d-dfb7-4f2b-bd5e-de6efd5f3971" />

---

## Project Objective

The goal of this project is to help an insurance company analyze customer, policy, and claims data by building a scalable data pipeline and creating business-ready analytical tables.

The pipeline answers questions such as:

- Which customers have the highest claim amount?
- What is the claim approval rate by gender?
- Which policy types have the most customers?
- Which customers have a high claim-to-coverage ratio?
- How much claim amount has been approved or rejected?

---

## Tech Stack

- Azure Databricks
- PySpark
- Spark SQL
- Delta Lake
- Azure Data Lake Storage Gen2
- Medallion Architecture
- Parquet
- GitHub

---

## Architecture

```text
Raw Source Data
Customer, Policy, Claims files
        |
        v
Bronze Layer
Raw parquet files stored in ADLS
        |
        v
Silver Layer
Cleaned and standardized Delta tables
        |
        v
Gold Layer
Joined and aggregated business table
        |
        v
Analytics Reports
Spark SQL reports and KPI analysis
```

---

## Repository Structure

```text
insurance-claims-analytics-databricks/
|
|-- README.md
|-- requirements.txt
|-- .gitignore
|
|-- configs/
|   |-- pipeline_config.yaml
|
|-- data/
|   |-- sample/
|       |-- customers.csv
|       |-- policies.csv
|       |-- claims.csv
|
|-- docs/
|   |-- architecture.md
|   |-- interview_questions.md
|
|-- notebooks/
|   |-- databricks_insurance_claims_pipeline.py
|   |-- original_insurance_notebook.ipynb
|
|-- sql/
|   |-- gold_reports.sql
|
|-- src/
|   |-- insurance_claims_pipeline.py
|
|-- tests/
    |-- test_data_quality.md
```

---

## Datasets

The project uses three insurance datasets:

### 1. Customers
Contains customer details such as:

- Customer ID
- Full name
- Gender
- Date of birth
- Contact details

### 2. Policies
Contains policy details such as:

- Policy ID
- Customer ID
- Policy type
- Policy status
- Start date
- Coverage amount

### 3. Claims
Contains claim details such as:

- Claim ID
- Policy ID
- Claim date
- Claim amount
- Claim status

Sample CSV files are available in `data/sample/` for reference.

---

## Pipeline Flow

### Bronze Layer

Raw data is loaded from Azure Data Lake Storage into Databricks.

```python
df_customers = spark.read.parquet(bronze_customer_path)
df_policies = spark.read.parquet(bronze_policy_path)
df_claims = spark.read.parquet(bronze_claim_path)
```

### Silver Layer

Data is cleaned and standardized.

Customer cleaning includes:

- Removing records with missing customer ID
- Casting customer ID to integer
- Standardizing customer name
- Converting date of birth to date format
- Replacing missing contact values
- Removing duplicate records

Policy cleaning includes:

- Standardizing policy type and status
- Converting start date to date format
- Casting coverage amount to numeric type
- Removing records with missing customer or policy IDs

Claims cleaning includes:

- Converting claim date to date format
- Casting claim amount to numeric type
- Standardizing claim status
- Removing records with missing policy ID

Silver tables created:

```text
silver_customers
silver_policies
silver_claims
```

### Gold Layer

The cleaned customer, policy, and claims data is joined and aggregated to create a customer-level claims summary table.

Gold table created:

```text
gold_insurance_claims_summary
```

---

## KPIs Generated

The Gold table calculates the following KPIs:

- Total claims
- Approved claims
- Rejected claims
- Total claim amount
- Average claim amount
- Total coverage amount
- Policy types
- First claim date
- Last claim date
- Claim-to-coverage ratio

---

## Business Reports

Spark SQL reports include:

1. Top 10 high-value customers by claim amount
2. Claim approval rate by gender
3. Claim-to-coverage ratio distribution
4. Customer count by policy type

Example:

```sql
SELECT CustomerName, TotalClaimAmount
FROM gold_insurance_claims_summary
ORDER BY TotalClaimAmount DESC
LIMIT 10;
```

---

## How to Run in Azure Databricks

1. Upload this repository to GitHub.
2. Open Azure Databricks.
3. Go to **Repos** and clone your GitHub repository.
4. Open `notebooks/databricks_insurance_claims_pipeline.py`.
5. Replace the ADLS paths in the notebook with your own storage paths.
6. Attach a Databricks cluster.
7. Run the notebook cell by cell.
8. Verify the Silver and Gold Delta tables.
9. Run the SQL reports from `sql/gold_reports.sql`.

---

## Resume Description

**Insurance Claims Analytics Pipeline | Azure Databricks, PySpark, Delta Lake, Spark SQL**

Built an end-to-end insurance claims analytics pipeline using Azure Databricks, PySpark, Delta Lake, and Azure Data Lake Storage. Implemented Medallion Architecture to process raw customer, policy, and claims data through Bronze, Silver, and Gold layers. Cleaned and standardized datasets by handling null values, casting data types, formatting dates, removing duplicates, and normalizing text fields. Created Gold-layer analytical tables to calculate KPIs such as total claims, approved claims, rejected claims, total claim amount, average claim amount, total coverage amount, and claim-to-coverage ratio.

---

## Future Improvements

- Add incremental loading using Auto Loader
- Add Databricks Workflows for scheduling
- Add Unity Catalog for governance
- Add data quality checks using Delta Live Tables expectations
- Add Power BI dashboard on top of Gold Delta tables
- Add CI/CD deployment using GitHub Actions and Databricks Asset Bundles
