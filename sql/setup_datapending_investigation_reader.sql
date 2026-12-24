-- REVIEW-ONLY provisioning template for the independent synthetic portfolio account.
-- DO NOT execute in an employer/customer environment.
-- Confirm the actual dbt relation names (custom schema generation may change them).
-- Run manually as an authorized operator with source SELECT and creation privileges.
-- Use fresh object names. These CREATE statements intentionally do not overwrite.
-- Verify a resource monitor/credit budget before starting the warehouse.

CREATE SCHEMA FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION;
CREATE WAREHOUSE DATAPENDING_PIPELINE_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;
CREATE ROLE DATAPENDING_PIPELINE_READER;

-- Only allowlisted aggregate observations, no raw keys, customer attributes or records.
CREATE SECURE VIEW FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION.DP_MONITORING_COUNTS AS
SELECT layer, object_name, row_count, checked_at
FROM FRAUD_DISPUTE_DB.MONITORING.MONITORING_PIPELINE_ROW_COUNTS
WHERE object_name IN (
 'RAW_CUSTOMERS','RAW_TRANSACTIONS','RAW_FRAUD_SIGNALS','RAW_DISPUTES','RAW_CHARGEBACK_OUTCOMES',
 'SILVER_TRANSACTIONS_ENRICHED','SILVER_DISPUTE_OUTCOMES',
 'GOLD_FRAUD_SUMMARY_BY_NETWORK','GOLD_DISPUTE_CHARGEBACK_SUMMARY_BY_NETWORK',
 'GOLD_DAILY_FRAUD_KPIS','GOLD_DAILY_DISPUTE_KPIS'
);

-- Count current Bronze join candidates WITHOUT multiplying transaction rows.
-- Reflects the current source relation, not proof of the last Silver build's semantics.
CREATE SECURE VIEW FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION.DP_CUSTOMER_LINEAGE_DAILY AS
WITH by_key AS (
    SELECT customer_id, account_id, COUNT(*) AS n
    FROM FRAUD_DISPUTE_DB.STAGING.BR_CUSTOMERS
    GROUP BY customer_id, account_id
), by_run AS (
    SELECT customer_id, account_id, pipeline_run_id, COUNT(*) AS n
    FROM FRAUD_DISPUTE_DB.STAGING.BR_CUSTOMERS
    GROUP BY customer_id, account_id, pipeline_run_id
), compared AS (
    SELECT TO_DATE(t.transaction_timestamp) AS event_day,
           COALESCE(k.n,0) AS key_matches, COALESCE(r.n,0) AS same_run_matches,
           CASE WHEN t.customer_id IS NULL OR TRIM(t.customer_id)='' OR
                t.account_id IS NULL OR TRIM(t.account_id)='' OR
                t.pipeline_run_id IS NULL OR TRIM(t.pipeline_run_id)=''
                THEN 1 ELSE 0 END AS invalid_key
    FROM FRAUD_DISPUTE_DB.STAGING.BR_TRANSACTIONS t
    LEFT JOIN by_key k ON t.customer_id=k.customer_id AND t.account_id=k.account_id
    LEFT JOIN by_run r ON t.customer_id=r.customer_id AND t.account_id=r.account_id AND t.pipeline_run_id=r.pipeline_run_id
)
SELECT event_day, COUNT(*) AS transaction_rows,
       SUM(invalid_key) AS invalid_key_rows,
       SUM(CASE WHEN invalid_key=0 AND key_matches=0 THEN 1 ELSE 0 END) AS no_business_match_rows,
       SUM(CASE WHEN invalid_key=0 AND key_matches>0 AND same_run_matches=0 THEN 1 ELSE 0 END) AS cross_run_only_rows,
       SUM(CASE WHEN invalid_key=0 AND key_matches=1 AND same_run_matches=0 THEN 1 ELSE 0 END) AS unique_cross_run_rows,
       SUM(CASE WHEN invalid_key=0 AND same_run_matches>0 THEN 1 ELSE 0 END) AS same_run_match_rows,
       SUM(CASE WHEN invalid_key=0 AND key_matches>1 THEN 1 ELSE 0 END) AS multiple_business_match_rows,
       SUM(CASE WHEN invalid_key=0 AND same_run_matches>1 THEN 1 ELSE 0 END) AS multiple_same_run_match_rows
FROM compared GROUP BY event_day;

-- Source-file presence is an observed lineage proxy, not proof of customer correctness.
CREATE SECURE VIEW FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION.DP_ENRICHMENT_DAILY AS
SELECT TO_DATE(transaction_timestamp) AS event_day,
       COUNT(*) AS silver_rows,
       COUNT(DISTINCT transaction_id) AS distinct_transaction_keys,
       SUM(CASE WHEN customer_source_file IS NULL THEN 1 ELSE 0 END) AS missing_customer_lineage_rows,
       MAX(modeled_at) AS silver_modeled_at
FROM FRAUD_DISPUTE_DB.STAGING.SILVER_TRANSACTIONS_ENRICHED
GROUP BY TO_DATE(transaction_timestamp);

-- Compare daily dispute totals under the same opened_date scope.
-- Amounts are exact as stored; this model does not establish a currency.
CREATE SECURE VIEW FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION.DP_DISPUTE_DAILY AS
WITH a AS (
    SELECT TO_DATE(opened_date) AS event_day, COUNT(*) AS n,
           COUNT(DISTINCT dispute_id) AS keys_n, SUM(dispute_amount) AS amount_n,
           SUM(CASE WHEN dispute_amount IS NULL THEN 1 ELSE 0 END) AS null_amount_n,
           SUM(CASE WHEN dispute_id IS NULL OR TRIM(dispute_id)='' THEN 1 ELSE 0 END) AS invalid_key_n
    FROM FRAUD_DISPUTE_DB.STAGING.BR_DISPUTES GROUP BY TO_DATE(opened_date)
), b AS (
    SELECT TO_DATE(opened_date) AS event_day, COUNT(*) AS n,
           COUNT(DISTINCT dispute_id) AS keys_n, SUM(dispute_amount) AS amount_n,
           SUM(CASE WHEN dispute_amount IS NULL THEN 1 ELSE 0 END) AS null_amount_n,
           SUM(CASE WHEN dispute_id IS NULL OR TRIM(dispute_id)='' THEN 1 ELSE 0 END) AS invalid_key_n
    FROM FRAUD_DISPUTE_DB.STAGING.SILVER_DISPUTE_OUTCOMES GROUP BY TO_DATE(opened_date)
)
SELECT COALESCE(a.event_day,b.event_day) AS event_day,
       COALESCE(a.n,0) AS bronze_rows, COALESCE(b.n,0) AS silver_rows,
       COALESCE(a.keys_n,0) AS bronze_keys, COALESCE(b.keys_n,0) AS silver_keys,
       COALESCE(a.amount_n,0) AS bronze_amount, COALESCE(b.amount_n,0) AS silver_amount,
       COALESCE(a.null_amount_n,0) AS bronze_null_amount_rows, COALESCE(b.null_amount_n,0) AS silver_null_amount_rows,
       COALESCE(a.invalid_key_n,0) AS bronze_invalid_key_rows, COALESCE(b.invalid_key_n,0) AS silver_invalid_key_rows
FROM a FULL OUTER JOIN b ON a.event_day=b.event_day;

GRANT USAGE ON WAREHOUSE DATAPENDING_PIPELINE_WH TO ROLE DATAPENDING_PIPELINE_READER;
GRANT USAGE ON DATABASE FRAUD_DISPUTE_DB TO ROLE DATAPENDING_PIPELINE_READER;
GRANT USAGE ON SCHEMA FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION TO ROLE DATAPENDING_PIPELINE_READER;
GRANT SELECT ON VIEW FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION.DP_MONITORING_COUNTS TO ROLE DATAPENDING_PIPELINE_READER;
GRANT SELECT ON VIEW FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION.DP_CUSTOMER_LINEAGE_DAILY TO ROLE DATAPENDING_PIPELINE_READER;
GRANT SELECT ON VIEW FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION.DP_ENRICHMENT_DAILY TO ROLE DATAPENDING_PIPELINE_READER;
GRANT SELECT ON VIEW FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION.DP_DISPUTE_DAILY TO ROLE DATAPENDING_PIPELINE_READER;
-- Separately review role inheritance and PUBLIC grants; use a dedicated personal service user.
-- GRANT ROLE DATAPENDING_PIPELINE_READER TO USER <YOUR_APPROVED_PERSONAL_USER>;
-- No role grants to the existing write-capable FRAUD_DISPUTE_ROLE. No future-table grants.
