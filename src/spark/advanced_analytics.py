"""Phase 4: Spark Structured Streaming with simulated sensor ingestion.

A producer thread replays four hours of real readings around air leak #2
(2020-05-29 22:00 to 2020-05-30 02:00) as small CSV files, one every few seconds.
Spark reads them as a stream, derives features, aggregates 30 minute event-time
windows sliding every 10 minutes, and raises an alert when the compressor is under
load for at least 80 % of a window. Latency is measured from the moment a file is
written until the updated window is available in Python.

Run: spark-submit --master "local[2]" src/spark/advanced_analytics.py
"""
import os
import shutil
import tempfile
import threading
import time

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
RAW = os.path.join(ROOT, "data", "raw", "MetroPT3(AirCompressor).csv")
RESULTS = os.path.join(ROOT, "results", "phase4")
START, END = "2020-05-29 22:00:00", "2020-05-30 02:00:00"
LEAK_START = "2020-05-29 23:30:00"
CHUNK = "10min"          # sensor time carried by one file
SEND_EVERY = 3.0         # seconds of wall clock between files
ALERT_LOADED_PCT = 80.0
FIELDS = ["timestamp", "TP3", "Motor_current", "Oil_temperature", "DV_eletric"]


def load_replay():
    parts = []
    for block in pd.read_csv(RAW, usecols=FIELDS, chunksize=200_000):
        parts.append(block[(block.timestamp >= START) & (block.timestamp < END)])
    data = pd.concat(parts).sort_values("timestamp")
    data["chunk"] = pd.to_datetime(data.timestamp).dt.floor(CHUNK)
    return data


def produce(data, folder, sent):
    """Simulated ingestion: one file per 10 minutes of sensor readings."""
    for i, (chunk, rows) in enumerate(data.groupby("chunk")):
        rows = rows[FIELDS].assign(sent_at=time.time())
        tmp = os.path.join(folder, f".part_{i:03d}.tmp")
        rows.to_csv(tmp, index=False)
        os.rename(tmp, os.path.join(folder, f"part_{i:03d}.csv"))  # appears atomically
        sent.append((i, str(chunk), len(rows)))
        print(f"[producer] file {i:02d}: sensor time {chunk}, {len(rows)} readings", flush=True)
        time.sleep(SEND_EVERY)


def main():
    os.makedirs(RESULTS, exist_ok=True)
    data = load_replay()
    print(f"Replaying {len(data):,} readings from {START} to {END}")
    work = tempfile.mkdtemp(prefix="stream_")
    incoming = os.path.join(work, "incoming")
    os.makedirs(incoming)

    spark = (SparkSession.builder.appName("Phase4-Streaming")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    schema = T.StructType([T.StructField("timestamp", T.TimestampType())]
                          + [T.StructField(c, T.DoubleType()) for c in FIELDS[1:] + ["sent_at"]])
    stream = (spark.readStream.schema(schema).option("header", True)
              .option("maxFilesPerTrigger", 1).csv(f"file://{incoming}"))

    # transformations: validate, rename, derive
    events = (stream.dropna()
              .withColumnRenamed("DV_eletric", "DV_electric")
              .filter(F.col("Motor_current").between(0, 12))
              .withColumn("is_loaded", F.col("DV_electric").cast("int")))

    # window analysis: 30 minute windows sliding every 10 minutes
    windows = (events.withWatermark("timestamp", "10 minutes")
               .groupBy(F.window("timestamp", "30 minutes", "10 minutes"))
               .agg(F.count("*").alias("readings"),
                    F.round(100 * F.avg("is_loaded"), 2).alias("loaded_pct"),
                    F.round(F.avg("Motor_current"), 3).alias("avg_current"),
                    F.round(F.avg("TP3"), 3).alias("avg_tp3"),
                    F.round(F.max("Oil_temperature"), 2).alias("max_oil"),
                    F.max("sent_at").alias("last_sent")))

    latest, latency = {}, []

    def on_batch(batch, batch_id):
        # format times inside Spark so they stay in the data's own clock (UTC session)
        rows = (batch.orderBy("window")
                .withColumn("window_start", F.date_format("window.start", "yyyy-MM-dd HH:mm:ss"))
                .withColumn("window_end", F.date_format("window.end", "yyyy-MM-dd HH:mm:ss"))
                .collect())
        now = time.time()
        if not rows:
            return
        delay = now - max(r["last_sent"] for r in rows)
        latency.append({"batch": batch_id, "updated_windows": len(rows), "latency_s": round(delay, 3)})
        print(f"\n--- micro-batch {batch_id}: {len(rows)} windows updated, latency {delay:.2f} s ---")
        for r in rows:
            start, end = r["window_start"], r["window_end"]
            alert = r["loaded_pct"] >= ALERT_LOADED_PCT and r["readings"] >= 90
            latest[start] = {"window_start": start, "window_end": end, "readings": r["readings"],
                             "loaded_pct": r["loaded_pct"], "avg_current": r["avg_current"],
                             "avg_tp3": r["avg_tp3"], "max_oil": r["max_oil"], "alert": int(alert)}
            print(f"  {start[11:16]}-{end[11:16]}  n={r['readings']:>3}  loaded={r['loaded_pct']:>6.1f}%  "
                  f"current={r['avg_current']:.2f} A  TP3={r['avg_tp3']:.2f}"
                  + ("   *** ALERT: continuous load ***" if alert else ""), flush=True)

    query = (windows.writeStream.outputMode("update").foreachBatch(on_batch)
             .option("checkpointLocation", f"file://{work}/checkpoint")
             .trigger(processingTime="1 second").start())
    try:
        sent = []
        producer = threading.Thread(target=produce, args=(data, incoming, sent))
        producer.start()
        producer.join()
        query.processAllAvailable()
        progress = [p for p in query.recentProgress if p["numInputRows"] > 0]
    finally:
        query.stop()
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)

    out = pd.DataFrame(latest.values()).sort_values("window_start")
    out.to_csv(os.path.join(RESULTS, "windows.csv"), index=False)
    lat = pd.DataFrame(latency)
    lat.to_csv(os.path.join(RESULTS, "latency.csv"), index=False)
    pd.DataFrame([{"batch": p["batchId"], "input_rows": p["numInputRows"],
                   "trigger_ms": p["durationMs"].get("triggerExecution")} for p in progress]
                 ).to_csv(os.path.join(RESULTS, "progress.csv"), index=False)
    print("\n=== SUMMARY ===")
    print(f"files sent: {len(sent)}, micro-batches: {len(lat)}, windows: {len(out)}")
    print(lat.latency_s.describe().round(3).to_string())
    alerts = out[out.alert == 1]
    if len(alerts):
        print(f"first alert window: {alerts.window_start.iloc[0]} to {alerts.window_end.iloc[0]} "
              f"(reported leak start {LEAK_START})")
    else:
        print("no alert raised")


if __name__ == "__main__":
    main()
