"""Phase 2: clean MetroPT-3 and build analytical features with PySpark.

Run inside the client container:
    spark-submit src/spark/clean_eda.py

The Phase 2 notebooks import the same functions. State-specific IQR fences and
outlier flags are calculated here once, then consumed by the notebooks.
"""

import os
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

BASE = os.environ.get("BDA_BASE", "hdfs:///project")
RAW_PATH = f"{BASE}/raw/metropt3.csv"
FAILURES_PATH = f"{BASE}/reference/failures.csv"
CLEAN_PATH = f"{BASE}/processed/metropt3_clean"

PRESSURES = ["TP2", "TP3", "H1", "DV_pressure", "Reservoirs"]
ANALOG = PRESSURES + ["Oil_temperature", "Motor_current"]
DIGITAL_RAW = [
    "COMP",
    "DV_eletric",
    "Towers",
    "MPG",
    "LPS",
    "Pressure_switch",
    "Oil_level",
    "Caudal_impulses",
]
DIGITAL = ["DV_electric" if c == "DV_eletric" else c for c in DIGITAL_RAW]

# Existing project limits retained; these should be backed by sensor documentation.
LIMITS = {
    **{c: (-0.5, 15.0) for c in PRESSURES},
    "Oil_temperature": (0.0, 120.0),
    "Motor_current": (0.0, 12.0),
}

IQR_MULTIPLIER = 1.5
IQR_ACCURACY = 10000


def log(message):
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def get_spark(app_name="MetroPT-Phase2"):
    master = os.environ.get("BDA_MASTER", "local[2]")
    spark = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", "1536m")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def load_raw(spark):
    """Read CSV using an explicit schema; malformed records are captured."""
    schema = T.StructType(
        [
            T.StructField("row_id", T.LongType()),
            T.StructField("timestamp", T.TimestampType()),
        ]
        + [T.StructField(c, T.DoubleType()) for c in ANALOG + DIGITAL_RAW]
        + [T.StructField("_corrupt", T.StringType())]
    )
    return (
        spark.read.schema(schema)
        .option("header", True)
        .option("columnNameOfCorruptRecord", "_corrupt")
        .option("enforceSchema", True)
        .csv(RAW_PATH)
        .cache()
    )


def load_failures(spark):
    schema = "failure_id INT, start_time TIMESTAMP, end_time TIMESTAMP, failure STRING"
    return spark.read.schema(schema).option("header", True).csv(FAILURES_PATH).cache()


def _count_if(df, conditions):
    """Count rows matching each condition in one aggregate action."""
    row = df.agg(
        *[
            F.sum(F.when(condition, 1).otherwise(0)).alias(name)
            for name, condition in conditions.items()
        ]
    ).first()
    return {name: int(row[name] or 0) for name in conditions}


def clean(raw):
    """Clean raw readings and return (DataFrame, audit report).

    Exact duplicate rows are removed. Distinct rows sharing a timestamp are
    retained and reported rather than arbitrarily choosing one sensor reading.
    """
    report = []
    log("1/4 reading the CSV from HDFS")
    total = raw.count()
    report.append(("rows read", total, "start"))

    corrupt = raw.filter(F.col("_corrupt").isNotNull()).count()
    report.append(("unparsable lines", corrupt, "removed"))
    df = raw.filter(F.col("_corrupt").isNull()).drop("_corrupt", "row_id")
    df = df.withColumnRenamed("DV_eletric", "DV_electric")
    report.append(("misspelled column name DV_eletric", 1, "renamed to DV_electric"))

    null_conditions = {c: F.col(c).isNull() for c in df.columns}
    nulls = _count_if(df, null_conditions)
    missing_cells = sum(nulls.values())
    rows_with_missing = df.filter(
        F.greatest(*[F.col(c).isNull().cast("int") for c in df.columns]) == 1
    ).count()
    report.append(("missing cells", missing_cells, "counted"))
    report.append(("rows containing missing values", rows_with_missing, "removed"))
    df = df.dropna()

    log("2/4 checking duplicates")
    before = df.count()
    df_exact = df.dropDuplicates().cache()
    after_exact = df_exact.count()
    report.append(("exact duplicate rows", before - after_exact, "removed"))

    # Do not discard conflicting readings just because their timestamps match.
    timestamp_counts = (
        df_exact.groupBy("timestamp").count().filter(F.col("count") > 1)
    )
    repeated_timestamp_groups = timestamp_counts.count()
    rows_in_repeated_groups = (
        timestamp_counts.agg(F.sum("count").alias("n")).first()["n"] or 0
    )
    report.append((
        "timestamps with multiple distinct records",
        repeated_timestamp_groups,
        f"retained {int(rows_in_repeated_groups):,} rows in these groups",
    ))

    log("3/4 checking values")
    noisy = F.lit(False)
    impossible = F.lit(False)
    negative = F.lit(False)

    for c in ANALOG:
        noisy = noisy | (F.col(c) != F.round(F.col(c), 4))

    for c, (low, high) in LIMITS.items():
        impossible = impossible | ~F.round(F.col(c), 4).between(low, high)

    # All listed digital signals are validated as binary, including Caudal_impulses.
    for c in DIGITAL:
        impossible = impossible | ~F.col(c).isin(0.0, 1.0)

    for c in PRESSURES:
        negative = negative | (F.round(F.col(c), 4) < 0)

    found = _count_if(
        df_exact,
        {
            "noisy": noisy,
            "impossible": impossible,
            "negative": negative & ~impossible,
        },
    )
    report.append((
        "floating point noise (e.g. -0.0120000000000004)",
        found["noisy"],
        "rounded to 4 decimals",
    ))
    report.append(("physically impossible values", found["impossible"], "rows removed"))
    report.append((
        "small negative pressures (-0.5 to 0 bar)",
        found["negative"],
        "kept as measured",
    ))

    df = df_exact
    for c in ANALOG:
        df = df.withColumn(c, F.round(F.col(c), 4))
    df = df.filter(~impossible)
    for c in DIGITAL:
        df = df.withColumn(c, F.col(c).cast("int"))

    log("4/4 caching cleaned readings")
    df = df.cache()
    report.append(("rows kept", df.count(), "end"))
    df_exact.unpersist()
    raw.unpersist()
    return df, report


def inconsistencies(df):
    """Signal contradictions; matching rows are reported but retained."""
    checks = {
        "COMP differs from MPG (documented as identical)": F.col("COMP") != F.col("MPG"),
        "no-intake (COMP=1) while outlet under load (DV_electric=1)":
            (F.col("COMP") == 1) & (F.col("DV_electric") == 1),
        "TP3 and Reservoirs differ by more than 0.5 bar":
            F.abs(F.col("TP3") - F.col("Reservoirs")) > 0.5,
        "low pressure alarm on although TP3 >= 7 bar":
            (F.col("LPS") == 1) & (F.col("TP3") >= 7),
        "TP3 < 7 bar but no low pressure alarm":
            (F.col("LPS") == 0) & (F.col("TP3") < 7),
        "current shows load but outlet valve is off":
            (F.col("Motor_current") >= 5.5) & (F.col("DV_electric") == 0),
        "Oil_level = 1 (documented as LOW oil)": F.col("Oil_level") == 1,
    }
    total = df.count()
    return [
        (name, n, round(100 * n / total, 3) if total else 0.0)
        for name, n in _count_if(df, checks).items()
    ]


def time_gaps(df, threshold_seconds=60):
    """Measure gaps between consecutive distinct timestamps."""
    timestamps = df.select("timestamp").dropDuplicates(["timestamp"])
    order = Window.orderBy("timestamp")
    steps = (
        timestamps.withColumn("previous", F.lag("timestamp").over(order))
        .withColumn(
            "gap_s",
            F.col("timestamp").cast("long") - F.col("previous").cast("long"),
        )
        .dropna()
        .cache()
    )
    summary = (
        steps.agg(
            F.expr("percentile_approx(gap_s, 0.5)").alias("median_step_s"),
            F.sum(F.when(F.col("gap_s") > threshold_seconds, 1).otherwise(0)).alias("gaps"),
            F.sum(
                F.when(F.col("gap_s") > threshold_seconds, F.col("gap_s")).otherwise(0)
            ).alias("lost_s"),
            (
                F.max(F.col("timestamp").cast("long"))
                - F.min(F.col("previous").cast("long"))
            ).alias("span_s"),
        )
        .first()
        .asDict()
    )
    largest = (
        steps.filter(F.col("gap_s") > threshold_seconds)
        .orderBy(F.desc("gap_s"))
        .limit(5)
        .select("previous", "timestamp", F.round(F.col("gap_s") / 3600, 2).alias("hours"))
    )
    steps.unpersist()
    return summary, largest


def compressor_state_expression():
    """Compressor state. DV_electric = 1 is the documented "working under load" signal.

    A fixed current threshold is not used for load: during leaks the current hovers
    around 5.5 A, so a threshold there would label loaded readings as offloaded.
    """
    return (
        F.when(F.col("Motor_current") < 2, "off")
        .when(F.col("DV_electric") == 1, "under_load")
        .when(F.col("Motor_current") >= 8, "starting")
        .otherwise("offloaded")
    )


def outlier_bounds_by_state(df):
    """Return dynamic Q1/Q3 and IQR fences for every observed state and analog sensor."""
    aggregations = []
    for sensor in ANALOG:
        aggregations.extend([
            F.percentile_approx(F.col(sensor), 0.25, IQR_ACCURACY).alias(f"{sensor}_q1"),
            F.percentile_approx(F.col(sensor), 0.75, IQR_ACCURACY).alias(f"{sensor}_q3"),
        ])

    quartiles = df.groupBy("state").agg(*aggregations)
    for sensor in ANALOG:
        q1 = F.col(f"{sensor}_q1")
        q3 = F.col(f"{sensor}_q3")
        iqr = q3 - q1
        quartiles = (
            quartiles
            .withColumn(f"{sensor}_iqr_lower", q1 - F.lit(IQR_MULTIPLIER) * iqr)
            .withColumn(f"{sensor}_iqr_upper", q3 + F.lit(IQR_MULTIPLIER) * iqr)
        )
    return quartiles


def add_features(df, failures):
    """Build state/calendar/failure features and state-specific IQR flags once."""
    df = (
        df.withColumn("state", compressor_state_expression())
        .withColumn("is_loaded", F.col("DV_electric").cast("int"))
        .withColumn("date", F.to_date("timestamp"))
        .withColumn("month", F.month("timestamp"))
        .withColumn("weekday", F.dayofweek("timestamp"))
        .withColumn("hour", F.hour("timestamp"))
        .withColumn("tp3_res_diff", F.round(F.col("TP3") - F.col("Reservoirs"), 4))
    )

    # Calculate state-specific fences once in the shared processing pipeline.
    bounds = outlier_bounds_by_state(df)
    df = df.join(F.broadcast(bounds), on="state", how="left")

    outlier_flags = []
    for sensor in ANALOG:
        flag_name = f"{sensor}_state_iqr_outlier"
        lower = F.col(f"{sensor}_iqr_lower")
        upper = F.col(f"{sensor}_iqr_upper")
        df = df.withColumn(
            flag_name,
            F.when(
                (F.col(sensor) < lower) | (F.col(sensor) > upper), 1
            ).otherwise(0).cast("int"),
        )
        outlier_flags.append(F.col(flag_name))

    df = df.withColumn("n_outliers", sum(outlier_flags, F.lit(0)))

    # Each reading is assigned to the matching failure window (24 h warning + event).
    windows = F.broadcast(
        failures.select(
            "failure_id",
            "start_time",
            "end_time",
            (F.col("start_time") - F.expr("INTERVAL 24 HOURS")).alias("warn_time"),
        )
    )
    condition = (F.col("timestamp") >= F.col("warn_time")) & (
        F.col("timestamp") <= F.col("end_time")
    )
    return (
        df.join(windows, condition, "left")
        .withColumn(
            "period",
            F.when(F.col("failure_id").isNull(), "normal")
            .when(F.col("timestamp") < F.col("start_time"), "pre_leak_24h")
            .otherwise("leak"),
        )
        .withColumn("is_leak", (F.col("period") == "leak").cast("int"))
        .drop("warn_time", "start_time", "end_time")
    )


def save_clean(df):
    df.repartition("month").write.mode("overwrite").partitionBy("month").parquet(CLEAN_PATH)


def main():
    spark = get_spark()
    try:
        log(f"Spark master: {spark.sparkContext.master}")
        df, report = clean(load_raw(spark))
        print("\n=== CLEANING REPORT ===")
        for problem, rows, action in report:
            print(f"{problem:<50} {rows:>12,}  {action}")

        log("building features and state-specific IQR flags")
        features = add_features(df, load_failures(spark))
        save_clean(features)

        saved = spark.read.parquet(CLEAN_PATH)
        print(f"Saved {saved.count():,} rows, {len(saved.columns)} columns to {CLEAN_PATH}")
        saved.groupBy("period").count().show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
