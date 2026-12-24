import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"scripts"))
from export_investigation_bundle import create_bundle, DATASETS, source_documents, validate_run_artifacts

class ExportTests(unittest.TestCase):
    def make_fixture(self,root,run):
        records={
          "customers":[{"customer_id":"PRIVATE_C","account_id":"PRIVATE_A","updated_at":"2026-01-01 00:00:00"}],
          "transactions":[{"transaction_id":f"PRIVATE_T{i}","customer_id":"PRIVATE_C","account_id":"PRIVATE_A","updated_at":"2026-01-01 00:00:00"} for i in range(2)],
          "fraud_signals":[{"transaction_id":"PRIVATE_T0","updated_at":"2026-01-01 00:00:00"}],
          "disputes":[{"dispute_id":"PRIVATE_D","updated_at":"2026-01-01 00:00:00"}],
          "chargeback_outcomes":[{"chargeback_id":"PRIVATE_B","updated_at":"2026-01-01 00:00:00"}],
        }
        raw=root/"data/raw"/run;valid=root/"data/validated"/run;reports=root/"data/validation_reports"/run;partition=root/"data/s3_partitioned"/run
        for d in (raw,valid,reports,partition):d.mkdir(parents=True)
        files={};part=[];total=0
        for dataset,rows in records.items():
            data="".join(json.dumps(x)+"\n" for x in rows).encode();name=dataset+".json"
            (raw/name).write_bytes(data);(valid/name).write_bytes(data);n=len(rows);total+=n
            files[dataset]={"file_name":name,"file_size_bytes":len(data),"record_count":n,"sha256":hashlib.sha256(data).hexdigest()}
            (reports/(dataset+"_validation_report.json")).write_text(json.dumps({"run_id":run,"dataset":dataset,"batch_status":"PASSED","contract_version":"v2","invalid_records":0,"total_records":n,"valid_records":n}))
            part.append({"dataset":dataset,"records_received":n,"records_partitioned":n})
        (raw/"raw_manifest.json").write_text(json.dumps({"run_id":run,"contract_version":"v2","generator_version":"2.0.0","seed":42,"files":files,"total_record_count":total}))
        (partition/"partition_manifest.json").write_text(json.dumps({"run_id":run,"records_received":total,"records_partitioned":total,"records_missing_date":0,"datasets":part}))

    def test_export_selection_no_raw_keys(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);run="20261223T120000Z_abcd1234";self.make_fixture(root,run)
            b=create_bundle(root,run,"a"*40,lambda p:(ROOT/p).read_bytes())
            self.assertEqual(b["selection_experiment"]["candidate_selected"],1)
            self.assertTrue(b["selection_experiment"]["checkpoint_unchanged_after_candidate"])
            self.assertEqual(b["selection_experiment"]["sample"]["transaction_aliases"],["T-001","T-002"])
            self.assertNotIn("PRIVATE_",json.dumps(b))
            self.assertFalse((root/"data/incremental_state").exists())

    def test_tampered_raw_fails_closed(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);run="20261223T120000Z_abcd1234";self.make_fixture(root,run)
            p=root/"data/raw"/run/"customers.json";p.write_bytes(p.read_bytes()+b" ")
            with self.assertRaises(ValueError):validate_run_artifacts(root,run)

    def test_source_provenance_and_bounds(self):
        docs=source_documents(lambda p:(ROOT/p).read_bytes(),"b"*40)
        self.assertEqual(len(docs),7)
        for doc in docs:
            self.assertEqual(hashlib.sha256(doc["text"].encode()).hexdigest(),doc["excerpt_sha256"])
            self.assertLessEqual(doc["line_end"]-doc["line_start"]+1,100)
        with self.assertRaises(ValueError):source_documents(lambda p:b"","b"*40)

if __name__=="__main__":unittest.main()
