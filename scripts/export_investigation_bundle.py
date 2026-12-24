"""Export a bounded, synthetic-only evidence bundle for DataPending.

Source excerpts are pinned to a Git commit. The run evidence is a local synthetic
snapshot and a scratch-only incremental selection experiment. No raw records,
credentials, warehouse writes, or production checkpoint changes are exported.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timedelta
from hashlib import sha256, sha1
from importlib.metadata import version
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

from incremental_selection import select_incremental_run, commit_candidate_checkpoint, checkpoint_fingerprint

ROOT = Path(__file__).resolve().parents[1]
DATASETS = ("customers","transactions","fraud_signals","disputes","chargeback_outcomes")
REPOSITORY = "samahmedQA/fraud-dispute-analytics-pipeline"
RUN_ID = re.compile(r"^\d{8}T\d{6}Z_[0-9a-f]{8}$")
DBT = "dbt/fraud_dispute_dbt/models/"
# Fixed paths and bounded line spans. No arbitrary file may be exported.
SOURCES = (
    ("PIPE-SILVER-TRANSACTIONS",DBT+"silver/silver_transactions_enriched.sql","Transaction enrichment model","Check whether the current-state customer business key still matches after one record changes.",None,None),
    ("PIPE-RAW-MERGE","sql/merge_raw_from_s3.sql","Incremental customer MERGE","Verify that updating a customer advances that row's lineage independently of unchanged transactions.","MERGE INTO RAW_CUSTOMERS AS target","MERGE INTO RAW_TRANSACTIONS AS target"),
    ("PIPE-SILVER-DISPUTES",DBT+"silver/silver_dispute_outcomes.sql","Dispute enrichment model","Inspect dependent dispute enrichment and preserve transaction grain before changing reporting logic.",None,None),
    ("PIPE-GOLD",DBT+"gold/gold_dispute_chargeback_summary_by_network.sql","Network dispute reporting","Check aggregate grain and reconcile affected records before recommending a reporting change.",None,None),
    ("PIPE-CONTRACT-CUSTOMERS","contracts/v2/customers.schema.json","V2 customer contract","Validate customer identity and updated_at against the versioned contract.",None,None),
    ("PIPE-CONTRACT-TRANSACTIONS","contracts/v2/transactions.schema.json","V2 transaction contract","Validate customer and account references and transaction identity against the versioned contract.",None,None),
    ("PIPE-MONITORING",DBT+"monitoring/monitoring_pipeline_row_counts.sql","Pipeline row-count monitoring","Check completeness and distinguish left-join attribute loss from lost transaction rows.",None,None),
)
MAX_FILE=8_000_000


def bounded(path: Path) -> bytes:
    with path.open("rb") as f: data=f.read(MAX_FILE+1)
    if len(data)>MAX_FILE: raise ValueError("Artifact exceeds export limit")
    return data


def read_json(path):return json.loads(bounded(path))
def lines(path):return [json.loads(x) for x in bounded(path).splitlines() if x.strip()]
def digest(data):return sha256(data).hexdigest()
def write_json(path,value):path.write_text(json.dumps(value,indent=2,sort_keys=True)+"\n",encoding="utf-8")


def source_documents(read_source, commit):
    if not re.fullmatch("[0-9a-f]{40}",commit):
        raise ValueError("A full Git commit SHA is required")
    result=[]
    for ident,path,title,action,start,end in SOURCES:
        raw=read_source(path)
        if not isinstance(raw,bytes) or len(raw)>100_000:raise ValueError("Invalid source artifact")
        text=raw.decode("utf-8");rows=text.splitlines()
        a=next((i for i,line in enumerate(rows) if line==start),-1) if start else 0
        b=next((i for i,line in enumerate(rows) if i>a and line==end),-1) if end else len(rows)
        if a<0 or b<=a or b-a>100:raise ValueError("Source excerpt boundary changed")
        excerpt="\n".join(rows[a:b])
        result.append({"id":ident,"path":path,"title":title,"action":action,"source_commit":commit,
                       "file_sha256":digest(raw),"git_blob_sha1":sha1(f"blob {len(raw)}\0".encode()+raw).hexdigest(),
                       "line_start":a+1,"line_end":b,"text":excerpt,"excerpt_sha256":digest(excerpt.encode())})
    return result


def validate_run_artifacts(root,run_id):
    if not RUN_ID.fullmatch(run_id):raise ValueError("Invalid run ID")
    raw=root/"data/raw"/run_id;validated=root/"data/validated"/run_id
    reports=root/"data/validation_reports"/run_id;part=root/"data/s3_partitioned"/run_id/"partition_manifest.json"
    manifest_path=raw/"raw_manifest.json";manifest=read_json(manifest_path)
    if manifest.get("run_id")!=run_id or manifest.get("contract_version")!="v2" or set(manifest.get("files",{}))!=set(DATASETS):
        raise ValueError("Expected matching V2 source manifest")
    counts=[]
    for name in DATASETS:
        metadata=manifest["files"][name];filename=name+".json"
        raw_bytes=bounded(raw/filename)
        if metadata.get("file_name")!=filename or digest(raw_bytes)!=metadata.get("sha256") or len(raw_bytes)!=metadata.get("file_size_bytes") or len(raw_bytes.splitlines())!=metadata.get("record_count"):
            raise ValueError("Raw input integrity failure")
        report_file=reports/(name+"_validation_report.json");report=read_json(report_file)
        if report.get("run_id")!=run_id or report.get("dataset")!=name or report.get("contract_version")!="v2" or report.get("batch_status")!="PASSED" or report.get("invalid_records")!=0:
            raise ValueError("Run must have passed validation")
        validated_bytes=bounded(validated/filename)
        count=len(validated_bytes.splitlines())
        # Validate totals without requiring identical JSON serialization.
        if not (count==metadata["record_count"]==report["total_records"]==report["valid_records"]):
            raise ValueError("Inconsistent artifact counts")
        # Confirm the validated population is exactly the accepted fictional raw snapshot.
        if [json.loads(x) for x in raw_bytes.splitlines()]!=[json.loads(x) for x in validated_bytes.splitlines()]:
            raise ValueError("Validated records differ from accepted raw input")
        counts.append({"dataset":name,"record_count":count,"validation_status":"PASSED","invalid_records":0,
                       "raw_sha256":metadata["sha256"],"validated_sha256":digest(validated_bytes),"validation_report_sha256":digest(bounded(report_file))})
    partition=read_json(part);total=sum(x["record_count"] for x in counts)
    if partition.get("run_id")!=run_id or partition.get("records_received")!=total or partition.get("records_partitioned")!=total or partition.get("records_missing_date")!=0 or manifest.get("total_record_count")!=total:
        raise ValueError("Partition totals do not reconcile")
    actual={x["dataset"]:(x["records_received"],x["records_partitioned"]) for x in partition["datasets"]}
    if actual!={x["dataset"]:(x["record_count"],x["record_count"]) for x in counts}:
        raise ValueError("Partition dataset counts do not reconcile")
    return {"run_id":run_id,"generator_version":manifest["generator_version"],"contract_version":"v2","seed":manifest["seed"],
            "total_records":total,"raw_manifest_sha256":digest(bounded(manifest_path)),
            "partition_manifest_sha256":digest(bounded(part)),"datasets":counts,
            "stages":["generate","validate","partition"],"runtime_versions":{x:version(x) for x in ("numpy","pandas","Faker","jsonschema")}}


def run_selection_experiment(root,run,meta):
    """Replay selection in a temp directory. Never use the platform checkpoint."""
    validated=root/"data/validated"/run;raw=root/"data/raw"/run
    customers=lines(validated/"customers.json");transactions=lines(validated/"transactions.json")
    counts=Counter((x["customer_id"],x["account_id"]) for x in transactions)
    eligible=sorted((x["customer_id"],x["account_id"]) for x in customers if 2<=counts[(x["customer_id"],x["account_id"])]<=12)
    if not eligible:raise ValueError("No bounded sample of related rows")
    chosen=eligible[0];sample_n=counts[chosen]
    candidate="20261223T120001Z_dab0caff" if run!="20261223T120001Z_dab0caff" else "20261223T120002Z_dab0caff"
    with tempfile.TemporaryDirectory(prefix="datapending-selection-") as tmp:
        t=Path(tmp);v=t/"validated";r=t/"raw";i=t/"incremental";checkpoint=t/"checkpoint.json"
        shutil.copytree(validated,v/run);(r/run).mkdir(parents=True);shutil.copy2(raw/"raw_manifest.json",r/run/"raw_manifest.json")
        base=select_incremental_run(run,validated_data_dir=v,raw_data_dir=r,incremental_data_dir=i,checkpoint_path=checkpoint)
        base_manifest=read_json(base/"selection_manifest.json")
        # A simulated committed baseline in scratch state only. No cloud execution.
        commit_candidate_checkpoint(run,incremental_data_dir=i,checkpoint_path=checkpoint)
        before=checkpoint_fingerprint(checkpoint)
        shutil.copytree(v/run,v/candidate);(r/candidate).mkdir(parents=True)
        newest=max(datetime.strptime(x["updated_at"],"%Y-%m-%d %H:%M:%S") for x in customers)+timedelta(seconds=1)
        changed=[dict(x,updated_at=newest.strftime("%Y-%m-%d %H:%M:%S")) if (x["customer_id"],x["account_id"])==chosen else x for x in customers]
        (v/candidate/"customers.json").write_text("".join(json.dumps(x,sort_keys=True)+"\n" for x in changed),encoding="utf-8")
        manifest=read_json(raw/"raw_manifest.json");manifest["run_id"]=candidate
        for name in DATASETS:
            source=v/candidate/(name+".json");destination=r/candidate/source.name
            shutil.copy2(source,destination);b=bounded(destination)
            manifest["files"][name].update(sha256=digest(b),file_size_bytes=len(b),record_count=len(b.splitlines()))
        write_json(r/candidate/"raw_manifest.json",manifest)
        out=select_incremental_run(candidate,validated_data_dir=v,raw_data_dir=r,incremental_data_dir=i,checkpoint_path=checkpoint)
        selected_manifest=read_json(out/"selection_manifest.json")
        selected={x["dataset"]:x["records_selected"] for x in selected_manifest["datasets"]}
        actual=lines(out/"customers.json")
        if base_manifest["records_selected"]!=meta["total_records"] or selected_manifest["records_received"]!=meta["total_records"] or selected!={n:1 if n=="customers" else 0 for n in DATASETS} or len(actual)!=1 or (actual[0]["customer_id"],actual[0]["account_id"])!=chosen or before!=checkpoint_fingerprint(checkpoint):
            raise ValueError("Controlled selection experiment did not establish expected case")
    # Only anonymized aliases/counts leave the pipeline. No names, raw keys or record fields.
    return {"kind":"scratch_incremental_selection","baseline_selected":base_manifest["records_selected"],
            "candidate_received":selected_manifest["records_received"],"candidate_selected":selected_manifest["records_selected"],
            "selected_by_dataset":selected,"checkpoint_unchanged_after_candidate":True,
            "sample":{"customer_alias":"C-001","account_alias":"A-001","transaction_aliases":[f"T-{n:03}" for n in range(1,sample_n+1)]},
            "limitations":["Candidate timestamp changed in scratch from a contract-validated baseline; candidate was not separately contract-validated.",
                           "Baseline checkpoint committed only in isolated test state; no AWS, Snowflake, dbt build, or production checkpoint operation.",
                           "Aliased sample preserves the selected customer's real synthetic transaction fanout, not original business keys."]}


def create_bundle(root,run_id,commit,read_source):
    meta=validate_run_artifacts(root,run_id)
    # Guard the local execution scripts against accidentally labeling a different source revision.
    execution_paths=("scripts/generate_data.py","scripts/validate_data_contracts.py","scripts/partition_data_for_s3.py","scripts/incremental_selection.py")
    meta["execution_source_sha256"]={}
    for path in execution_paths:
        pinned=read_source(path)
        if (ROOT/path).read_bytes()!=pinned:raise ValueError("Execution script differs from requested commit")
        meta["execution_source_sha256"][path]=digest(pinned)
    docs=source_documents(read_source,commit)
    experiment=run_selection_experiment(root,run_id,meta)
    return {"schema_version":"1.0","synthetic":True,"repository":REPOSITORY,"source_commit":commit,
            "pipeline_run":meta,"selection_experiment":experiment,"documents":docs}


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--run-id",required=True);p.add_argument("--output",type=Path,required=True);p.add_argument("--commit",default="HEAD");p.add_argument("--confirm-synthetic",action="store_true")
    args=p.parse_args()
    if not args.confirm_synthetic:p.error("Explicit --confirm-synthetic required for this portfolio export")
    # Resolve the revision to a full commit, then read only fixed tracked paths.
    if args.commit!="HEAD" and not re.fullmatch("[0-9a-f]{40}",args.commit):p.error("--commit must be HEAD or a full SHA")
    commit=subprocess.check_output(["git","-C",str(ROOT),"rev-parse",args.commit+"^{commit}"],text=True).strip()
    def read_source(path):
        return subprocess.check_output(["git","-C",str(ROOT),"show",f"{commit}:{path}"])
    bundle=create_bundle(ROOT,args.run_id,commit,read_source)
    if args.output.exists():p.error("Output already exists; choose a new file")
    args.output.parent.mkdir(parents=True,exist_ok=True)
    with args.output.open("x",encoding="utf-8") as f:json.dump(bundle,f,indent=2,sort_keys=True);f.write("\n")
    print("Synthetic investigation bundle exported:",args.output)


if __name__=="__main__":main()
