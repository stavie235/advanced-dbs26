"""
Zitoumeno 0: "mesi vathmologia kritikwn ana etos" se 3 ekdoxes.

  mode = infer   -> JSON me schema inference
  mode = schema  -> JSON me rito schema
  mode = parquet -> Parquet (partitioned by year)

Xrisi (to trexei to run_q0.sh):
  spark-submit ... compare_formats.py <mode> <rep>
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType,
)

MODE = sys.argv[1]
REP = int(sys.argv[2]) if len(sys.argv) > 2 else 1
RAW = "/home/stavie/advdb/raw"
PQ = "/home/stavie/advdb/parquet"

review_schema = StructType([
    StructField("review_id", StringType()),
    StructField("user_id", StringType()),
    StructField("business_id", StringType()),
    StructField("stars", DoubleType()),
    StructField("useful", IntegerType()),
    StructField("funny", IntegerType()),
    StructField("cool", IntegerType()),
    StructField("text", StringType()),
    StructField("date", StringType()),
])

spark = SparkSession.builder.appName(f"q0-{MODE}-rep{REP}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def build_query():
    if MODE == "infer":
        # To inference kanei diko tou perasma sta dedomena edw, sto read.
        df = spark.read.json(f"{RAW}/yelp_academic_dataset_review.json")
        df = df.withColumn("year", F.year(F.to_timestamp("date")))
    elif MODE == "schema":
        df = (spark.read.schema(review_schema)
              .json(f"{RAW}/yelp_academic_dataset_review.json"))
        df = df.withColumn("year", F.year(F.to_timestamp("date")))
    elif MODE == "parquet":
        df = spark.read.parquet(f"{PQ}/review")   # to year einai partition column
    else:
        raise ValueError(f"agnwsto mode: {MODE}")

    return (df.groupBy("year")
            .agg(F.round(F.avg("stars"), 3).alias("avg_stars"),
                 F.count("*").alias("n_reviews"))
            .orderBy("year"))


# O xronos metraei apo to read mexri to collect (mazi me to inference).
t0 = time.time()
q = build_query()
rows = q.collect()
elapsed = time.time() - t0

print(f"RESULT mode={MODE} rep={REP} seconds={elapsed:.2f}")

if REP == 1:
    for r in rows:
        print(r)
    print(f"===== explain ({MODE}) =====")
    q.explain(mode="formatted")

spark.stop()
