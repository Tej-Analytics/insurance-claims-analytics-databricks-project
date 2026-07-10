# Data Quality Test Scenarios

These checks can be implemented using PySpark, Great Expectations, or Databricks expectations.

## Customer Checks

- `cust_id` should not be null.
- `cust_id` should be unique in the customer table.
- `CustomerName` should not be blank.
- `Date_of_Birth` should be a valid date.

## Policy Checks

- `policy_id` should not be null.
- `cust_id` should not be null.
- `Coverage_Amount` should be numeric.
- `Coverage_Amount` should be greater than zero.
- `status` should contain valid values such as Active or Inactive.

## Claim Checks

- `claim_id` should not be null.
- `policy_id` should not be null.
- `claim_amount` should be numeric.
- `claim_amount` should be greater than or equal to zero.
- `status` should contain valid values such as Approved, Rejected, or Pending.

## Gold Table Checks

- `TotalClaims` should be greater than or equal to `ApprovedClaims + RejectedClaims`.
- `ClaimToCoverageRatio` should not be negative.
- `TotalClaimAmount` should not be negative.
