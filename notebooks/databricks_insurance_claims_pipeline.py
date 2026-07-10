# Databricks notebook source
# MAGIC %md
# MAGIC # Insurance Claims Analytics Pipeline
# MAGIC
# MAGIC **Tech stack:** Azure Databricks, PySpark, Delta Lake, Spark SQL, Azure Data Lake Storage  
# MAGIC **Architecture:** Bronze -> Silver -> Gold Medallion Architecture

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configure source paths and target tables
# MAGIC Replace the ADLS paths with your own storage account, container, and folder structure.

# COMMAND ----------

bronze_customer_path = "abfss://<container>@<storage-account>.dfs.core.windows.net/insurance/bronze/customer/customers.parquet"
bronze_policy_path = "abfss://<container>@<storage-account>.dfs.core.windows.net/insurance/bronze/policy/policies.parquet"
bronze_claim_path = "abfss://<container>@<storage-account>.dfs.core.windows.net/insurance/bronze/claim/claims.parquet"

silver_customer_table = "silver_customers"
silver_policy_table = "silver_policies"
silver_claim_table = "silver_claims"
gold_summary_table = "gold_insurance_claims_summary"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load raw data - Bronze layer

# COMMAND ----------

df_customers = spark.read.parquet(bronze_customer_path)
df_policies = spark.read.parquet(bronze_policy_path)
df_claims = spark.read.parquet(bronze_claim_path)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Clean customer data - Silver layer

# COMMAND ----------

df_customers_clean = (
    df_customers
    .dropna(subset=["cust_id"])
    .withColumn("cust_id", col("cust_id").cast("int"))
    .withColumn("CustomerName", initcap(trim(col("Full Name"))))
    .withColumn("Date_of_Birth", to_date(col("Date_of_Birth")))
    .withColumn("Contact", when(col("Contact").isNull(), "Not Provided").otherwise(col("Contact")))
    .drop("Full Name")
    .dropDuplicates()
)

display(df_customers_clean)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Clean policy data - Silver layer

# COMMAND ----------

df_policies_clean = (
    df_policies
    .withColumn("policy_Type", initcap(trim(col("policy_Type"))))
    .withColumn("status", initcap(trim(col("status"))))
    .withColumn("Start_Date", to_date(col("Start_Date"), "dd/MM/yyyy"))
    .withColumn("Coverage_Amount", when(col("Coverage_Amount") == "not available", None).otherwise(col("Coverage_Amount").cast("double")))
    .withColumn("cust_id", col("cust_id").cast("int"))
    .dropna(subset=["cust_id", "policy_id"])
    .dropDuplicates(["policy_id"])
)

display(df_policies_clean)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Clean claims data - Silver layer

# COMMAND ----------

df_claims_clean = (
    df_claims
    .withColumn("claim_date", to_date(col("claim_date")))
    .withColumn("claim_amount", col("claim_amount").cast("double"))
    .withColumn("status", initcap(trim(col("status"))))
    .dropna(subset=["policy_id"])
    .dropDuplicates(["claim_id"])
)

display(df_claims_clean)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Save Silver Delta tables

# COMMAND ----------

df_customers_clean.write.mode("overwrite").format("delta").saveAsTable(silver_customer_table)
df_policies_clean.write.mode("overwrite").format("delta").saveAsTable(silver_policy_table)
df_claims_clean.write.mode("overwrite").format("delta").saveAsTable(silver_claim_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Build Gold table

# COMMAND ----------

df_joined = (
    df_claims_clean.alias("c")
    .join(df_policies_clean.alias("p"), col("c.policy_id") == col("p.policy_id"), "inner")
    .join(df_customers_clean.alias("cu"), col("p.cust_id") == col("cu.cust_id"), "inner")
)

df_gold_summary = (
    df_joined.groupBy("cu.cust_id", "cu.CustomerName", "cu.Gender")
    .agg(
        count("c.claim_id").alias("TotalClaims"),
        count(when(lower(col("c.status")) == "approved", True)).alias("ApprovedClaims"),
        count(when(lower(col("c.status")) == "rejected", True)).alias("RejectedClaims"),
        round(sum("c.claim_amount"), 2).alias("TotalClaimAmount"),
        round(avg("c.claim_amount"), 2).alias("AvgClaimAmount"),
        collect_set(lower(col("p.policy_Type"))).alias("PolicyTypesArray"),
        round(sum("p.Coverage_Amount"), 2).alias("TotalCoverageAmount"),
        min("c.claim_date").alias("FirstClaimDate"),
        max("c.claim_date").alias("LastClaimDate"),
    )
    .withColumn("PolicyTypes", concat_ws(", ", col("PolicyTypesArray")))
    .withColumn("ClaimToCoverageRatio", round((col("TotalClaimAmount") / col("TotalCoverageAmount")) * 100, 2))
    .drop("PolicyTypesArray")
)

display(df_gold_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Save Gold Delta table

# COMMAND ----------

df_gold_summary.write.mode("overwrite").format("delta").saveAsTable(gold_summary_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Business reports using Spark SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT CustomerName, TotalClaimAmount
# MAGIC FROM gold_insurance_claims_summary
# MAGIC ORDER BY TotalClaimAmount DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT Gender,
# MAGIC        SUM(ApprovedClaims) AS ApprovedClaims,
# MAGIC        SUM(RejectedClaims) AS RejectedClaims,
# MAGIC        ROUND(SUM(ApprovedClaims) * 100.0 / SUM(TotalClaims), 2) AS ApprovalRate
# MAGIC FROM gold_insurance_claims_summary
# MAGIC GROUP BY Gender;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT CustomerName, ClaimToCoverageRatio
# MAGIC FROM gold_insurance_claims_summary
# MAGIC WHERE ClaimToCoverageRatio IS NOT NULL
# MAGIC ORDER BY ClaimToCoverageRatio DESC;
