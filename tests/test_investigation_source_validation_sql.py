"""Static regression guard for the independent operator reference query."""
from pathlib import Path
import re
import unittest

SQL = (Path(__file__).resolve().parents[1]/"sql/validate_datapending_investigation_sources.sql").read_text()
BODY = "\n".join(line for line in SQL.splitlines() if not line.lstrip().startswith("--"))


class SourceValidationTemplate(unittest.TestCase):
    def test_reference_reads_models_not_investigator_views(self):
        self.assertNotIn("DATAPENDING_INVESTIGATION.", BODY)
        for table in ("BR_TRANSACTIONS", "BR_CUSTOMERS", "BR_DISPUTES",
                      "SILVER_TRANSACTIONS_ENRICHED", "SILVER_DISPUTE_OUTCOMES"):
            self.assertIn("FRAUD_DISPUTE_DB.STAGING."+table, BODY)
        self.assertIn("AND EXISTS", BODY)
        self.assertIn("AND NOT EXISTS", BODY)
        self.assertNotRegex(BODY, r"(?i)\b(?:INSERT INTO|UPDATE|DELETE FROM|CREATE|ALTER|DROP|MERGE INTO|GRANT|TRUNCATE)\b")
        self.assertIn("BETWEEN 1 AND 31", BODY)

    def test_expected_reference_metrics(self):
        for name in ("bronze_transaction_rows", "cross_run_only_rows", "silver_transaction_rows",
                     "missing_customer_lineage_rows", "bronze_dispute_rows", "silver_dispute_rows",
                     "bronze_dispute_amount", "silver_dispute_amount"):
            self.assertEqual(BODY.count("'"+name+"'"), 1)
        self.assertIn("TO_JSON(OBJECT_CONSTRUCT", BODY)
