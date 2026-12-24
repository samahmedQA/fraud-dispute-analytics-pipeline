"""Static review guardrails; do not provision or connect to Snowflake in CI."""
from pathlib import Path
import re
import unittest


SQL = (Path(__file__).resolve().parents[1] / "sql/setup_datapending_investigation_reader.sql").read_text()
BODY = "\n".join(line for line in SQL.splitlines() if not line.lstrip().startswith("--"))
ROLE = "DATAPENDING_PIPELINE_READER"
SCHEMA = "FRAUD_DISPUTE_DB.DATAPENDING_INVESTIGATION"
VIEWS = {"DP_MONITORING_COUNTS", "DP_CUSTOMER_LINEAGE_DAILY", "DP_ENRICHMENT_DAILY", "DP_DISPUTE_DAILY"}


class InvestigationReaderTemplate(unittest.TestCase):
    def test_only_expected_secure_views_and_role_grants(self):
        created = set(re.findall(r"CREATE SECURE VIEW "+re.escape(SCHEMA)+r"\.(\w+) AS", BODY))
        self.assertEqual(created, VIEWS)
        selects = set(re.findall(r"GRANT SELECT ON VIEW "+re.escape(SCHEMA)+r"\.(\w+) TO ROLE "+ROLE+r";", BODY))
        self.assertEqual(selects, VIEWS)
        grants = re.findall(r"(?m)^GRANT .+;", BODY)
        self.assertEqual(len(grants), 7)
        self.assertTrue(all(grant.endswith(" TO ROLE "+ROLE+";") for grant in grants))
        self.assertNotRegex(BODY, r"(?i)GRANT (?:ALL|OWNERSHIP|INSERT|UPDATE|DELETE|CREATE|ROLE)|ON FUTURE|CREATE OR REPLACE")

    def test_grouped_customer_join_and_provenance(self):
        self.assertIn("GROUP BY customer_id, account_id", BODY)
        self.assertIn("GROUP BY customer_id, account_id, pipeline_run_id", BODY)
        self.assertIn("LEFT JOIN by_key", BODY)
        self.assertIn("LEFT JOIN by_run", BODY)
        self.assertIn("customer_source_file IS NULL", BODY)
        self.assertIn("FULL OUTER JOIN", BODY)
        self.assertIn("INITIALLY_SUSPENDED = TRUE", BODY)
