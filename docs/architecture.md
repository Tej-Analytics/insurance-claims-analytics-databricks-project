# Architecture

This project follows a Medallion Architecture pattern in Azure Databricks.

```text
Source Files / ADLS
        |
        v
Bronze Layer
Raw customer, policy, and claim parquet files
        |
        v
Silver Layer
Cleaned Delta tables:
- silver_customers
- silver_policies
- silver_claims
        |
        v
Gold Layer
Business-ready analytics table:
- gold_insurance_claims_summary
        |
        v
Reports / Dashboards
- High-value customers
- Claim approval rate by gender
- Claim-to-coverage ratio
- Customer count by policy type
```

## Bronze Layer

The Bronze layer stores raw data as received from the source system. In this project, the raw datasets are:

- Customers
- Policies
- Claims

## Silver Layer

The Silver layer contains cleaned and standardized Delta tables. Cleaning steps include:

- Dropping records with missing key fields
- Casting data types
- Formatting date columns
- Standardizing text values
- Replacing missing contact details
- Removing duplicate records

## Gold Layer

The Gold layer is designed for business reporting and analytics. It joins customer, policy, and claim records and calculates KPIs such as:

- Total claims
- Approved claims
- Rejected claims
- Total claim amount
- Average claim amount
- Total coverage amount
- First and last claim dates
- Claim-to-coverage ratio
