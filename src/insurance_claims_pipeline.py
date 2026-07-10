"""
Insurance Claims Analytics Pipeline

Reusable PySpark transformation functions for an Azure Databricks insurance
claims analytics project. The same logic can be called from a Databricks
notebook, Databricks Workflow, or unit/integration test.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    avg,
    col,
    collect_set,
    concat_ws,
    count,
    explode,
    initcap,
    lower,
    min,
    max,
    round,
    split,
    sum,
    to_date,
    trim,
    when,
)


def clean_customers(df_customers: DataFrame) -> DataFrame:
    """Clean and standardize customer records."""
    return (
        df_customers
        .dropna(subset=["cust_id"])
        .withColumn("cust_id", col("cust_id").cast("int"))
        .withColumn("CustomerName", initcap(trim(col("Full Name"))))
        .withColumn("Date_of_Birth", to_date(col("Date_of_Birth")))
        .withColumn(
            "Contact",
            when(col("Contact").isNull(), "Not Provided").otherwise(col("Contact")),
        )
        .drop("Full Name")
        .dropDuplicates()
    )


def clean_policies(df_policies: DataFrame) -> DataFrame:
    """Clean and standardize policy records."""
    return (
        df_policies
        .withColumn("policy_Type", initcap(trim(col("policy_Type"))))
        .withColumn("status", initcap(trim(col("status"))))
        .withColumn("Start_Date", to_date(col("Start_Date"), "dd/MM/yyyy"))
        .withColumn(
            "Coverage_Amount",
            when(col("Coverage_Amount") == "not available", None)
            .otherwise(col("Coverage_Amount").cast("double")),
        )
        .withColumn("cust_id", col("cust_id").cast("int"))
        .dropna(subset=["cust_id", "policy_id"])
        .dropDuplicates(["policy_id"])
    )


def clean_claims(df_claims: DataFrame) -> DataFrame:
    """Clean and standardize claim records."""
    return (
        df_claims
        .withColumn("claim_date", to_date(col("claim_date")))
        .withColumn("claim_amount", col("claim_amount").cast("double"))
        .withColumn("status", initcap(trim(col("status"))))
        .dropna(subset=["policy_id"])
        .dropDuplicates(["claim_id"])
    )


def build_gold_claims_summary(
    df_customers_clean: DataFrame,
    df_policies_clean: DataFrame,
    df_claims_clean: DataFrame,
) -> DataFrame:
    """Join Silver tables and generate customer-level insurance KPIs."""
    df_joined = (
        df_claims_clean.alias("c")
        .join(df_policies_clean.alias("p"), col("c.policy_id") == col("p.policy_id"), "inner")
        .join(df_customers_clean.alias("cu"), col("p.cust_id") == col("cu.cust_id"), "inner")
    )

    return (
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
        .withColumn(
            "ClaimToCoverageRatio",
            round((col("TotalClaimAmount") / col("TotalCoverageAmount")) * 100, 2),
        )
        .drop("PolicyTypesArray")
    )


def build_policy_type_summary(df_gold_claims_summary: DataFrame) -> DataFrame:
    """Create customer count by policy type from the Gold summary table."""
    return (
        df_gold_claims_summary
        .withColumn("PolicyType", explode(split(col("PolicyTypes"), ",\\s*")))
        .groupBy("PolicyType")
        .agg(count("*").alias("CustomerCount"))
    )
