from pyspark.sql import SparkSession
from pyspark.sql.functions import col, rand, isnan

SOURCE = "hdfs://namenode:8020/project/processed/metropt3_clean"
BASE = "hdfs://namenode:8020/project/phase3"

spark = SparkSession.builder.appName("Phase3-Prepare").getOrCreate()

df = spark.read.parquet(SOURCE)

# Keep only the columns required by our common analytical task.
data = df.select(
    col("month").cast("int").alias("month"),
    col("Motor_current").cast("double").alias("motor_current"),
).filter(
    col("month").isNotNull()
    & col("motor_current").isNotNull()
    & ~isnan(col("motor_current"))
)

print("Prepared schema:")
data.printSchema()

for name, fraction in [("10", 0.10), ("50", 0.50), ("100", 1.0)]:
    if fraction == 1.0:
        sample_df = data
    else:
        sample_df = data.filter(rand(seed=42) < fraction)

    output = f"{BASE}/input_{name}"

    (
        sample_df.rdd.map(
            lambda r: f"{r['month']}\t{r['motor_current']}"
        ).saveAsTextFile(output)
    )

    print(f"Created {output}")
    print("Rows:", sample_df.count())

spark.stop()
