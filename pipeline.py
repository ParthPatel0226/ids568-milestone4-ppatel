"""
Distributed feature engineering pipeline using PySpark.
Compares local (pandas) vs distributed (PySpark) execution.
"""
import argparse
import os
import time
import hashlib
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


# ── Helpers ───────────────────────────────────────────────────────────────────

def hash_dataframe(df: pd.DataFrame) -> str:
    """Compute deterministic hash of dataframe for reproducibility check."""
    return hashlib.md5(pd.util.hash_pandas_object(df).values.tobytes()).hexdigest()


# ── LOCAL (pandas) pipeline ───────────────────────────────────────────────────

def run_local(input_path: str, output_dir: str):
    print("\n[LOCAL] Starting pandas pipeline...")
    t0 = time.time()

    df = pd.read_csv(input_path)

    # Feature engineering
    df["spend_per_click"]    = (df["spend"] / (df["clicks"] + 1)).round(4)
    df["income_bracket"]     = pd.cut(df["income"],
                                       bins=[0,50000,100000,150000,200001],
                                       labels=["low","mid","high","premium"])
    df["engagement_score"]   = (
        df["page_views"] * 0.3 +
        df["clicks"]     * 0.5 +
        (df["session_time"] / 60) * 0.2
    ).round(4)
    df["high_value"]         = (df["spend"] > df["spend"].quantile(0.75)).astype(int)
    df["is_mobile"]          = (df["device"] == "mobile").astype(int)
    df = pd.get_dummies(df, columns=["country_code"], drop_first=True)

    os.makedirs(output_dir, exist_ok=True)
    out_path = os.path.join(output_dir, "local_output.csv")
    df.to_csv(out_path, index=False)

    elapsed = time.time() - t0
    mem_mb  = df.memory_usage(deep=True).sum() / 1024 / 1024
    print(f"[LOCAL] Done in {elapsed:.2f}s | Rows: {len(df):,} | Memory: {mem_mb:.1f} MB")
    return {"runtime_s": round(elapsed, 2), "rows": len(df), "memory_mb": round(mem_mb, 1)}


# ── DISTRIBUTED (PySpark) pipeline ───────────────────────────────────────────

def run_distributed(input_path: str, output_dir: str, partitions: int = 8):
    print(f"\n[SPARK] Starting PySpark pipeline (partitions={partitions})...")

    import os
    os.environ["HADOOP_HOME"] = "C:/hadoop"
    os.environ["PYSPARK_PYTHON"] = "python"

    t0 = time.time()

    spark = (SparkSession.builder
             .appName("DistributedFeatureEngineering")
             .master("local[*]")
             .config("spark.sql.shuffle.partitions", str(partitions))
             .config("spark.driver.memory", "4g")
             .config("spark.sql.execution.arrow.pyspark.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.csv(input_path, header=True, inferSchema=True)
    df = df.repartition(partitions)

    spend_quantile = df.approxQuantile("spend", [0.75], 0.01)[0]

    df = (df
          .withColumn("spend_per_click",
                      F.round(F.col("spend") / (F.col("clicks") + 1), 4))
          .withColumn("income_bracket",
                      F.when(F.col("income") <= 50000,  "low")
                       .when(F.col("income") <= 100000, "mid")
                       .when(F.col("income") <= 150000, "high")
                       .otherwise("premium"))
          .withColumn("engagement_score",
                      F.round(
                          F.col("page_views") * 0.3 +
                          F.col("clicks")     * 0.5 +
                          (F.col("session_time") / 60) * 0.2, 4))
          .withColumn("high_value",
                      F.when(F.col("spend") > spend_quantile, 1).otherwise(0))
          .withColumn("is_mobile",
                      F.when(F.col("device") == "mobile", 1).otherwise(0))
    )

    # Collect to pandas and save — avoids Hadoop/winutils requirement
    os.makedirs(output_dir, exist_ok=True)
    result = df.toPandas()
    out_path = os.path.join(output_dir, "spark_output.csv")
    result.to_csv(out_path, index=False)

    row_count = len(result)
    elapsed = time.time() - t0
    print(f"[SPARK] Done in {elapsed:.2f}s | Rows: {row_count:,} | Partitions: {partitions}")
    spark.stop()
    return {"runtime_s": round(elapsed, 2), "rows": row_count, "partitions": partitions}


# ── Main ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input",      type=str, default="data/synthetic.csv")
    parser.add_argument("--output",     type=str, default="output/")
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--mode",       type=str, default="both",
                        choices=["local", "distributed", "both"])
    args = parser.parse_args()

    results = {}

    if args.mode in ("local", "both"):
        results["local"] = run_local(args.input, args.output)

    if args.mode in ("distributed", "both"):
        results["distributed"] = run_distributed(args.input, args.output, args.partitions)

    print("\n========== BENCHMARK RESULTS ==========")
    for mode, metrics in results.items():
        print(f"{mode.upper()}: {metrics}")

    if "local" in results and "distributed" in results:
        speedup = results["local"]["runtime_s"] / results["distributed"]["runtime_s"]
        print(f"Speedup: {speedup:.2f}x")
    print("=======================================")