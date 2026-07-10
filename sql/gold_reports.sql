-- Top 10 high-value customers by claim amount
SELECT CustomerName, TotalClaimAmount
FROM gold_insurance_claims_summary
ORDER BY TotalClaimAmount DESC
LIMIT 10;

-- Claim approval rate by gender
SELECT Gender,
       SUM(ApprovedClaims) AS ApprovedClaims,
       SUM(RejectedClaims) AS RejectedClaims,
       ROUND(SUM(ApprovedClaims) * 100.0 / SUM(TotalClaims), 2) AS ApprovalRate
FROM gold_insurance_claims_summary
GROUP BY Gender;

-- Claim-to-coverage ratio distribution
SELECT CustomerName, ClaimToCoverageRatio
FROM gold_insurance_claims_summary
WHERE ClaimToCoverageRatio IS NOT NULL
ORDER BY ClaimToCoverageRatio DESC;

-- Customer count by policy type
WITH exploded_policy_types AS (
    SELECT EXPLODE(SPLIT(PolicyTypes, ',\\s*')) AS PolicyType
    FROM gold_insurance_claims_summary
)
SELECT PolicyType, COUNT(*) AS CustomerCount
FROM exploded_policy_types
GROUP BY PolicyType
ORDER BY CustomerCount DESC;
