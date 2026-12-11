"""Run pinned main through actual Spark Structured Streaming in the Docker lab."""
import argparse
import hashlib
import importlib.metadata
import json
import re
import sys
import time
from contextlib import closing
from datetime import date
from pathlib import Path

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from pymongo import MongoClient
from pyspark.sql import SparkSession, functions as F

from experiments.snapshots import dump, fingerprint

ROOT = Path(__file__).resolve().parents[1]
BASE = "6672e84702ba0d0f1a57e4be7aca273f33fd94f9"
IDENTITY = ["topic", "partition", "offset"]
CONNECT = "kafka:9092"
ML_SCHEMA = "source string, series_id string, indicator string, month date, median_value double"


def replace_once(code, old, new):
    if code.count(old) != 1:
        raise ValueError(f"Pinned source marker changed: {old!r}")
    return code.replace(old, new, 1)


def storage(root):
    paths = list(root.rglob("part-*.parquet"))
    return {"files": len(paths), "bytes": sum(p.stat().st_size for p in paths)}


def main_source(script):
    return (ROOT / script).read_text(encoding="utf-8")


def normalization(code):
    start = code.index("# every message is json")
    end = code.index("# remove repeats", start)
    return code[start:end]


def with_identity(code):
    return replace_once(code, '.alias("d")).select("d.*")',
                        '.alias("d"), *IDENTITY, "timestamp").select("d.*", *IDENTITY, "timestamp")')


def execution_config(spark):
    keys = ["spark.sql.session.timeZone", "spark.sql.shuffle.partitions",
            "spark.sql.adaptive.enabled", "spark.driver.memory", "spark.scheduler.mode"]
    return dict(spark=spark.version, app_id=spark.sparkContext.applicationId,
                scala=spark.sparkContext._jvm.scala.util.Properties.versionNumberString(),
                java=spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
                python=sys.version.split()[0], master=spark.sparkContext.master,
                packages={p: importlib.metadata.version(p) for p in ["numpy","pymongo","kafka-python"]},
                conf={k: spark.conf.get(k, None) for k in keys})


def prepare_stream(code, output, topic, instrumented):
    code = replace_once(code, '"market-data"', repr(topic))
    code = code.replace("hdfs://namenode:9000/market-data/clean/", f"{output}/").replace(
                        "hdfs://namenode:9000/market-data/checkpoints/clean/", f"{output}/checkpoint/")
    code = replace_once(code, 'client["market"]', f"client[{topic!r}]")
    code = code.replace('.trigger(processingTime="10 seconds")', '.trigger(availableNow=True)')
    if instrumented:
        code = with_identity(code)
        code = replace_once(code, '"unit", "description", "ingested_at")\nclean_query',
                            '"unit", "description", "ingested_at", "ingested_ts", "indicator_key", '
                            '"indicator_raw", *IDENTITY, "timestamp")\nclean_query')
        code = replace_once(code, '"value", "ingested_at", "reject_reason")\nbad_query',
                            '"value", "ingested_at", "reject_reason", "obs_date", "indicator_key", '
                            '"value_num", *IDENTITY, "timestamp")\nbad_query')
    return replace_once(code, "spark.streams.awaitAnyTermination()", "")


def write_monthly(spark, topic, output):
    with MongoClient("mongodb://mongodb:27017") as client:
        docs = list(client[topic]["monthly"].find({}, {"_id": 0, "updated_at": 0}))
    docs.sort(key=lambda d: (d["source"] or "", d["series_id"] or "", d["indicator"] or "", d["month"]))
    dump(output / "monthly.json", docs)
    rows = [(d["source"], d["series_id"], d["indicator"], date.fromisoformat(d["month"]),
             d["median_value"], d["min_value"], d["max_value"], d["n_obs"]) for d in docs]
    spark.createDataFrame(rows, ML_SCHEMA + ", min_value double,max_value double,n_obs long").write.parquet(
        str(output / "monthly"))
    return fingerprint(json.dumps(d, sort_keys=True, separators=(",", ":")) for d in docs), len(docs)


def stream(args, output):
    snapshot = json.loads((args.input / "manifest.json").read_text(encoding="utf-8"))
    topic = args.topic
    instrumented = args.mode == "v1-stream"
    with closing(KafkaAdminClient(bootstrap_servers=CONNECT)) as admin:
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    code = main_source("stream_clean.py")
    adapted = prepare_stream(code, output, topic, instrumented)
    (output / "stream-adapter.py.txt").write_text(adapted, encoding="utf-8")
    stages, acknowledgments = [], []
    cursor, observed_runtime = 0, 0.0
    try:
        with closing(KafkaProducer(bootstrap_servers=CONNECT, acks="all", linger_ms=30)) as producer:
            for i, path in enumerate(sorted(args.input.glob("batch-*.ndjson"))):
                payloads = path.read_bytes().splitlines()
                sent = [producer.send(topic, value=p, partition=0) for p in payloads]
                producer.flush(90)
                offsets = [f.get(timeout=10).offset for f in sent]
                assert offsets == list(range(cursor, cursor + len(payloads))), offsets[:10]
                start, cursor = cursor, cursor + len(payloads)
                acknowledgments.append(dict(batch=i, start=start, end_exclusive=cursor,
                                            actual_count=len(offsets), payload_sha256=fingerprint(payloads)))
                env = dict(IDENTITY=IDENTITY)
                begin = time.perf_counter()
                exec(compile(adapted, "isolated/stream_clean.py", "exec"), env)
                queries = {name: env[f"{name}_query"] for name in ("clean", "bad", "monthly")}
                for query in queries.values():
                    if not query.awaitTermination(180):
                        raise TimeoutError("availableNow streaming query did not finish")
                seconds = time.perf_counter() - begin
                observed_runtime += seconds
                progresses = {k: q.recentProgress for k, q in queries.items()}
                for name, progress in progresses.items():
                    ends = [p["sources"][0]["endOffset"] for p in progress if p["sources"]]
                    assert ends and ends[-1][topic]["0"] == cursor, (name, ends)
                stages.append(dict(batch=i, start=start, end_exclusive=cursor, seconds=seconds,
                                   progress=progresses))
                dump(output / "progress.json", stages)
        assert cursor == snapshot["count"]
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", CONNECT)
               .option("subscribe", topic).option("startingOffsets", "earliest").option("failOnDataLoss", "true")
               .load().select(F.lit(snapshot["snapshot_id"]).alias("snapshot_id"),
                              F.col("value").alias("payload"), *IDENTITY, F.col("timestamp").alias("kafka_timestamp")))
        def capture():
            query = (raw.writeStream.format("parquet").option("path", str(output / "raw"))
                     .option("checkpointLocation", str(output / "checkpoint" / "raw"))
                     .trigger(availableNow=True).start())
            if not query.awaitTermination(180):
                raise TimeoutError("raw capture did not finish")
            return query.recentProgress

        captured = capture()
        restarted = capture()
        assert sum(p["numInputRows"] for p in restarted) == 0, restarted
        rows = spark.read.parquet(str(output / "raw")).select("offset", "payload").orderBy("offset")
        payloads = []
        for expected, row in enumerate(rows.toLocalIterator()):
            assert row.offset == expected
            payloads.append(row.payload)
        assert len(payloads) == cursor and fingerprint(payloads) == snapshot["payload_sha256"]
        digest, monthly_count = write_monthly(spark, topic, output)
        stats = {}
        schemas = {}
        for name in ("clean", "quarantine", "monthly", "raw"):
            frame = spark.read.parquet(str(output / name))
            group = frame.groupBy("reject_reason").count().collect() if name == "quarantine" else []
            stats[name] = dict(storage(output / name), rows=frame.count(),
                               **({"reasons": {r[0]: r[1] for r in group}} if group else {}))
            schemas[name] = frame.schema.jsonValue()
        dump(output / "manifest.json", dict(status="complete", version=args.mode, topic=topic, partition=0,
             snapshot=snapshot, main_sha=BASE, source_sha256=hashlib.sha256(code.encode()).hexdigest(),
             runtime_seconds=observed_runtime, monthly_file_sha256=digest, monthly_rows=monthly_count,
             acknowledgments=acknowledgments, raw_capture_progress=captured,
             restart_raw_input=sum(p["numInputRows"] for p in restarted), config=execution_config(spark),
             storage=stats, schemas=schemas, backend="local Parquet + isolated Kafka/MongoDB",
             measurement="three streaming queries from start through availableNow drain"))
    finally:
        spark.stop()


def m0(args, output):
    main = main_source("predict.py")
    code = replace_once(main, 'client["market"]', f"client[{args.topic!r}]")
    code = code.replace("hdfs://namenode:9000/market-data/clean/ml/", f"{output}/ml/")
    (output / "predict-adapter.py.txt").write_text(code, encoding="utf-8")
    spark = SparkSession.builder.getOrCreate()
    config = execution_config(spark)
    started = time.perf_counter()
    env = {}
    exec(compile(code, "isolated/predict.py", "exec"), env)
    bundle = json.loads((args.input / "manifest.json").read_text(encoding="utf-8"))
    dump(output / "manifest.json", dict(status="complete", version="M0", main_sha=BASE,
         source_sha256=hashlib.sha256(main.encode()).hexdigest(), monthly_file_sha256=bundle["monthly_file_sha256"],
         runtime_seconds=time.perf_counter() - started, champion=env["best"], features=env["feats"],
         n=[env["cut1"],env["cut2"]-env["cut1"],env["n"]-env["cut2"]], config=config))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["v0", "v1-stream", "m0"])
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("topic")
    args = parser.parse_args()
    if not re.fullmatch(r"ggmtest_[a-z0-9_]+", args.topic):
        parser.error("topic/database must start with ggmtest_ and use lowercase ASCII")
    args.input = args.input.resolve()
    output = args.output.resolve()
    if ROOT / ".lab" not in output.parents:
        parser.error("output must be inside the checkout .lab directory")
    if args.mode == "m0":
        manifest = json.loads((args.input / "manifest.json").read_text(encoding="utf-8"))
        if manifest.get("topic") != args.topic or manifest.get("status") != "complete":
            parser.error("M0 requires the matching completed V0 streaming run")
    output.mkdir(parents=True, exist_ok=False)
    try:
        (m0 if args.mode == "m0" else stream)(args, output)
    except Exception as error:
        dump(output / "manifest.json", dict(status="failed", version=args.mode, error=str(error)))
        raise


if __name__ == "__main__":
    main()
