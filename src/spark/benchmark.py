import csv
import os
import time
import pandas as pd

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType
from pyspark.sql.functions import count, sum as spark_sum

BASE = "hdfs://namenode:8020/project/phase3"
LOCAL_BASE = "/workspace/results/phase3"
RUN_ID = os.environ["PHASE3_RUN_ID"]

spark = SparkSession.builder.appName("Phase3-Final-Benchmark").getOrCreate()
sc = spark.sparkContext

schema = StructType([
    StructField("month", IntegerType(), False),
    StructField("motor_current", DoubleType(), False),
])

def compare(expected, actual, method):
    for month, (count_, total, average) in expected.items():
        if month not in actual:
            raise AssertionError(f"{method}: missing month {month}")

        c, s, a = actual[month]

        assert count_ == c, f"{method}: count mismatch month {month}"
        assert abs(total - s) < 1e-5, f"{method}: sum mismatch month {month}"
        assert abs(average - a) < 1e-5, f"{method}: average mismatch month {month}"

    assert len(expected) == len(actual), f"{method}: unexpected months"

# Load Hadoop execution times
hadoop_times = {}

with open(f"{LOCAL_BASE}/hadoop_times_{RUN_ID}.csv") as f:
    for row in csv.DictReader(f):
        hadoop_times[row["size"]] = float(row["execution_time_sec"])

all_results = []

for size in ["10", "50", "100"]:
    print(f"\n========== DATA SIZE {size}% ==========")

    # 1. Pandas
    local_path = f"{LOCAL_BASE}/input_{size}.tsv"

    start = time.perf_counter()

    pdf = pd.read_csv(
        local_path,
        sep="\t",
        names=["month", "motor_current"],
        dtype={"month": "int32", "motor_current": "float64"},
    )

    pandas_group = pdf.groupby("month")["motor_current"].agg(
        ["count", "sum", "mean"]
    )

    pandas_result = {
        int(month): (int(row["count"]), float(row["sum"]), float(row["mean"]))
        for month, row in pandas_group.iterrows()
    }

    pandas_time = time.perf_counter() - start

    # 2. Hadoop MapReduce result
    hadoop_path = f"{LOCAL_BASE}/mr_bench_{RUN_ID}_{size}.tsv"

    hadoop_df = pd.read_csv(
        hadoop_path,
        sep="\t",
        names=["month", "count", "total", "average"],
    )

    hadoop_result = {
        int(row.month): (int(row["count"]), float(row["total"]), float(row["average"]))
        for _, row in hadoop_df.iterrows()
    }

    compare(pandas_result, hadoop_result, "Hadoop MapReduce")

    # 3. PySpark RDD
    start = time.perf_counter()

    rdd = (
        sc.textFile(f"{BASE}/input_{size}")
        .map(lambda line: line.split("\t"))
        .map(lambda x: (int(x[0]), (1, float(x[1]))))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    )

    rdd_result = {
        month: (count_, total, total / count_)
        for month, (count_, total) in rdd.collect()
    }

    rdd_time = time.perf_counter() - start

    # 4. PySpark DataFrame
    start = time.perf_counter()

    df = spark.read.option("sep", "\t").schema(schema).csv(
        f"{BASE}/input_{size}"
    )

    rows = (
        df.groupBy("month")
        .agg(
            count("*").alias("count"),
            spark_sum("motor_current").alias("total"),
            (spark_sum("motor_current") / count("*")).alias("average"),
        )
        .collect()
    )

    dataframe_result = {
        row["month"]: (row["count"], row["total"], row["average"])
        for row in rows
    }

    dataframe_time = time.perf_counter() - start

    # Correctness checks against Pandas
    compare(pandas_result, rdd_result, "PySpark RDD")
    compare(pandas_result, dataframe_result, "PySpark DataFrame")

    print("Hadoop MapReduce: MATCH")
    print("Pandas: MATCH")
    print("PySpark RDD: MATCH")
    print("PySpark DataFrame: MATCH")

    all_results.extend([
        {"size": size, "method": "Pandas",
         "execution_time_sec": pandas_time},
        {"size": size, "method": "Hadoop MapReduce",
         "execution_time_sec": hadoop_times[size]},
        {"size": size, "method": "PySpark RDD",
         "execution_time_sec": rdd_time},
        {"size": size, "method": "PySpark DataFrame",
         "execution_time_sec": dataframe_time},
    ])

output_file = f"{LOCAL_BASE}/benchmark_results.csv"

with open(output_file, "w", newline="") as f:
    writer = csv.DictWriter(
        f, fieldnames=["size", "method", "execution_time_sec"]
    )
    writer.writeheader()
    writer.writerows(all_results)

print("\n========== FINAL BENCHMARK ==========")
print(pd.DataFrame(all_results).pivot(
    index="size", columns="method", values="execution_time_sec"
).to_string())

print(f"\nSaved: {output_file}")

spark.stop()
