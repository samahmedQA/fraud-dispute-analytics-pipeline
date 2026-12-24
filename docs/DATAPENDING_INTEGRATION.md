# DataPending investigation export (portfolio)

This integrates the independent synthetic financial data platform with the DataPending
investigation backend using a bounded, versioned evidence bundle. It preserves separation
between source infrastructure and the AI workspace. No employer/customer data is used.

## Export an already-generated local synthetic run

Run the existing pipeline in its safe local mode (generation, validation, partitioning)
using the documented development environment. Then, from the repository root:

```bash
python scripts/export_investigation_bundle.py --run-id YOUR_RUN_ID \
  --commit HEAD --confirm-synthetic --output /safe/path/pipeline_bundle.json
```

The exporter requires a valid V2 run, matching source manifest file hashes/counts,
passed validation reports, matching validated records and consistent partition totals.
It resolves a full Git commit and reads only a fixed set of committed public portfolio
SQL and contract excerpts. The four execution scripts in the working tree must match the
selected commit. The bundle includes the source revision, file and excerpt fingerprints,
line spans, run counts and artifact hashes. These are integrity/provenance metadata,
not independently authenticated evidence that an earlier run executed a specific revision.

The exporter uses the original incremental_selection implementation in an isolated
temporary directory, simulates a committed baseline there, changes one eligible
customer's updated_at and verifies the candidate selects exactly one customer and zero
other records without advancing the isolated committed checkpoint. The candidate is a
controlled selection test derived from the validated baseline, not a separately validated
full pipeline run or a real production update. The original platform checkpoint is
never opened for mutation. Only counts and synthetic aliases representing the selected
customer's related transaction sample are exported; no raw customer or transaction
records, credentials or dataset files leave the project.

## Integration

Transfer the resulting JSON to the companion DataPending Engine's packaged
knowledge/pipeline_bundle.json after review. Re-run its pipeline workflow tests/benchmark
and confirm retrieved source citations match the pinned revision. The DataPending graph
inspects the actual same-run join and MERGE lineage assignment and executes a fixed
SQLite projection on the aliased sample. It does not execute the full Snowflake SQL,
change any Snowflake object, or prove a defect in a live environment.

The companion project provides a matched baseline control (no counterfactual or
remediation needed) and a controlled lineage-change case. Live Snowflake read-only
integration and isolated warehouse verification are later milestones.

## Test

```bash
python -m unittest discover -s tests -p test_investigation_bundle.py -v
```

Keep generated bundles outside the public website. Only the bounded evidence summary
and cited public source excerpts should be served to the public browser.
