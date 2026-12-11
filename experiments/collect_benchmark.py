"""Compare materialized V2 outputs and summarize measured Spark event logs (requires pyarrow)."""
import argparse
import json
import math
import statistics
from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq

from experiments.snapshots import dump


def compare(a,b):
    if isinstance(a,float) and isinstance(b,float):
        return a == b or (math.isnan(a) and math.isnan(b)) or math.isclose(a,b,rel_tol=1e-10,abs_tol=1e-10)
    if isinstance(a,dict) and isinstance(b,dict):
        return a.keys() == b.keys() and all(compare(a[k],b[k]) for k in a)
    if isinstance(a,list) and isinstance(b,list):
        return len(a) == len(b) and all(compare(x,y) for x,y in zip(a,b))
    return a == b


def table(path):
    data = pq.read_table(path)
    keys = ["topic","partition","offset","audit_type"] if "offset" in data.column_names else ["series_key","month"]
    return sorted(data.to_pylist(),key=lambda r:tuple(r[k] for k in keys if k in r))


def event_metrics(path):
    result = Counter()
    for line in path.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        kind = event["Event"]
        if kind == "SparkListenerJobStart":
            result["jobs"] += 1
        elif kind == "SparkListenerStageSubmitted":
            result["submitted_stages"] += 1
        elif kind == "SparkListenerTaskEnd":
            task = event.get("Task Metrics", {})
            if event["Task End Reason"]["Reason"] != "Success":
                result["failed_tasks"] += 1
                continue
            result["tasks"] += 1
            result["shuffle_read_bytes"] += sum(task.get("Shuffle Read Metrics",{}).get(key,0) for key in
                                                ["Local Bytes Read","Remote Bytes Read"])
            result["shuffle_written_bytes"] += task.get("Shuffle Write Metrics",{}).get("Shuffle Bytes Written",0)
            result["disk_spilled_bytes"] += task.get("Disk Bytes Spilled",0)
    return dict(result)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--label",default="bench")
    p.add_argument("--output",type=Path,required=True)
    args = p.parse_args()
    root = Path(".lab")
    rows, reference = [], {}
    for path in sorted((root/"runs").glob(f"{args.label}-*")):
        file = path/"manifest.json"
        if not file.is_file():
            continue
        m = json.loads(file.read_text())
        assert m["status"] == "complete"
        for name, dataset in m["datasets"].items():
            data = table(path/name)
            if name in reference:
                original, schema = reference[name]
                assert compare(data,original) and dataset["schema"] == schema, (path,name)
            else:
                reference[name] = (data,dataset["schema"])
        events = event_metrics(root/"events"/m["config"]["app_id"])
        rows.append(dict(run=path.name,optimized=m["optimized"],processing_seconds=m["timings_seconds"]["processing"],
                         write_seconds=sum(m["timings_seconds"][name] for name in m["datasets"]), **events))
    assert rows and {r["optimized"] for r in rows} == {True, False}
    medians = {str(opt):statistics.median(r["processing_seconds"] for r in rows if r["optimized"] == opt)
               for opt in (False,True)}
    dump(args.output,dict(runs=rows,same_schema_and_rows=True,numeric_tolerance=1e-10,
                          medians_processing_seconds=medians))


if __name__ == "__main__":
    main()
