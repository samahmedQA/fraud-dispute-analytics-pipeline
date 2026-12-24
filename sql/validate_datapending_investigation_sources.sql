-- OPERATOR-ONLY. Personal synthetic portfolio account, not the MCP reader.
-- Verify actual dbt relation names in the deployed catalog before running.
-- Execute only with authorized source read access and an approved compute budget.
-- Pause pipeline ingestion/dbt rebuilds or otherwise hold all sources stable
-- while collecting this baseline and running the MCP validator.
-- Change the dates to a known loaded interval, 1-31 days, half-open.
SET DP_VALIDATION_START = '2026-07-01';
SET DP_VALIDATION_END = '2026-08-01';

-- Independent direct-source aggregates, not the four MCP views.
-- This output contains only selected aggregated counts and amount strings.
-- Copy the single BASELINE_JSON cell exactly into a LOCAL baseline.json.
WITH transactions_in_scope AS (
    SELECT customer_id, account_id, pipeline_run_id
    FROM FRAUD_DISPUTE_DB.STAGING.BR_TRANSACTIONS
    WHERE TO_DATE(transaction_timestamp) >= TO_DATE($DP_VALIDATION_START)
      AND TO_DATE(transaction_timestamp) < TO_DATE($DP_VALIDATION_END)
), cross_run AS (
    SELECT COUNT(*) AS n
    FROM transactions_in_scope t
    WHERE t.customer_id IS NOT NULL AND TRIM(t.customer_id) <> ''
      AND t.account_id IS NOT NULL AND TRIM(t.account_id) <> ''
      AND t.pipeline_run_id IS NOT NULL AND TRIM(t.pipeline_run_id) <> ''
      AND EXISTS (
          SELECT 1 FROM FRAUD_DISPUTE_DB.STAGING.BR_CUSTOMERS c
          WHERE c.customer_id=t.customer_id AND c.account_id=t.account_id
      )
      AND NOT EXISTS (
          SELECT 1 FROM FRAUD_DISPUTE_DB.STAGING.BR_CUSTOMERS c
          WHERE c.customer_id=t.customer_id AND c.account_id=t.account_id
            AND c.pipeline_run_id=t.pipeline_run_id
      )
), bronze_transactions AS (
    SELECT COUNT(*) AS n FROM transactions_in_scope
), silver_transactions AS (
    SELECT COUNT(*) AS n,
           COALESCE(COUNT_IF(customer_source_file IS NULL), 0) AS missing_lineage
    FROM FRAUD_DISPUTE_DB.STAGING.SILVER_TRANSACTIONS_ENRICHED
    WHERE TO_DATE(transaction_timestamp) >= TO_DATE($DP_VALIDATION_START)
      AND TO_DATE(transaction_timestamp) < TO_DATE($DP_VALIDATION_END)
), bronze_disputes AS (
    SELECT COUNT(*) AS n, TO_VARCHAR(COALESCE(SUM(dispute_amount), 0)) AS amount
    FROM FRAUD_DISPUTE_DB.STAGING.BR_DISPUTES
    WHERE TO_DATE(opened_date) >= TO_DATE($DP_VALIDATION_START)
      AND TO_DATE(opened_date) < TO_DATE($DP_VALIDATION_END)
), silver_disputes AS (
    SELECT COUNT(*) AS n, TO_VARCHAR(COALESCE(SUM(dispute_amount), 0)) AS amount
    FROM FRAUD_DISPUTE_DB.STAGING.SILVER_DISPUTE_OUTCOMES
    WHERE TO_DATE(opened_date) >= TO_DATE($DP_VALIDATION_START)
      AND TO_DATE(opened_date) < TO_DATE($DP_VALIDATION_END)
)
SELECT TO_JSON(OBJECT_CONSTRUCT(
    'schema', 'datapending.source-baseline.v1',
    'window', OBJECT_CONSTRUCT('start', $DP_VALIDATION_START, 'end_exclusive', $DP_VALIDATION_END),
    'metrics', OBJECT_CONSTRUCT(
        'bronze_transaction_rows', bt.n,
        'cross_run_only_rows', cr.n,
        'silver_transaction_rows', st.n,
        'missing_customer_lineage_rows', st.missing_lineage,
        'bronze_dispute_rows', bd.n,
        'silver_dispute_rows', sd.n,
        'bronze_dispute_amount', bd.amount,
        'silver_dispute_amount', sd.amount
    )
)) AS BASELINE_JSON
FROM bronze_transactions bt CROSS JOIN cross_run cr CROSS JOIN silver_transactions st
CROSS JOIN bronze_disputes bd CROSS JOIN silver_disputes sd
WHERE DATEDIFF(day, TO_DATE($DP_VALIDATION_START), TO_DATE($DP_VALIDATION_END)) BETWEEN 1 AND 31;
