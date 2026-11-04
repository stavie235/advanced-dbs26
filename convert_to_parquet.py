"""
Zitoumeno 0: metatropi Yelp / GloVe / ACS se Parquet me rita dilomeno schema.

Xrisi:
  spark-submit --master spark://stavie-B650M-D3HP:7077 \
    --driver-memory 2g \
    --executor-cores 1 --executor-memory 2g --total-executor-cores 4 \
    convert_to_parquet.py /home/stavie/advdb/raw /home/stavie/advdb/parquet

Prosoxi: apolyto path (oxi ~), giati oi executors den katalavainoun to ~.
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType,
)

RAW = sys.argv[1] if len(sys.argv) > 1 else "/home/stavie/advdb/raw"
OUT = sys.argv[2] if len(sys.argv) > 2 else "/home/stavie/advdb/parquet"

spark = SparkSession.builder.appName("convert-to-parquet").getOrCreate()


def timed(label, fn):
    t0 = time.time()
    fn()
    print(f"[{label}] {time.time() - t0:.1f} s")


# ---------------------------------------------------------------- business
business_schema = StructType([
    StructField("business_id", StringType()),
    StructField("name", StringType()),
    StructField("address", StringType()),
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("postal_code", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("stars", DoubleType()),
    StructField("review_count", IntegerType()),
    StructField("is_open", IntegerType()),
    StructField("attributes", StringType()),   # JSON object -> STRING (parse_json argotera)
    StructField("categories", StringType()),
    StructField("hours", StringType()),        # JSON object -> STRING
])


def convert_business():
    (spark.read.schema(business_schema)
     .json(f"{RAW}/yelp_academic_dataset_business.json")
     .write.mode("overwrite").parquet(f"{OUT}/business"))


# ------------------------------------------------------------------ review
review_schema = StructType([
    StructField("review_id", StringType()),
    StructField("user_id", StringType()),
    StructField("business_id", StringType()),
    StructField("stars", DoubleType()),
    StructField("useful", IntegerType()),
    StructField("funny", IntegerType()),
    StructField("cool", IntegerType()),
    StructField("text", StringType()),
    StructField("date", StringType()),         # "2018-07-07 22:09:11", ginetai timestamp parakato
])


def convert_review():
    (spark.read.schema(review_schema)
     .json(f"{RAW}/yelp_academic_dataset_review.json")
     .withColumn("date", F.to_timestamp("date"))
     .withColumn("year", F.year("date"))
     .write.mode("overwrite").partitionBy("year")
     .parquet(f"{OUT}/review"))


# -------------------------------------------------------------------- user
# Afisame eksw to "friends" (poly megalo kai den xreiazetai se kanena erotima).
user_schema = StructType([
    StructField("user_id", StringType()),
    StructField("name", StringType()),
    StructField("review_count", IntegerType()),
    StructField("yelping_since", StringType()),
    StructField("useful", IntegerType()),
    StructField("funny", IntegerType()),
    StructField("cool", IntegerType()),
    StructField("elite", StringType()),        # p.x. "2015,2016,2017" - prosoxi sta "20,20"
    StructField("fans", IntegerType()),
    StructField("average_stars", DoubleType()),
])


def convert_user():
    (spark.read.schema(user_schema)
     .json(f"{RAW}/yelp_academic_dataset_user.json")
     .withColumn("yelping_since", F.to_timestamp("yelping_since"))
     .write.mode("overwrite").parquet(f"{OUT}/user"))


# ------------------------------------------------------------------- GloVe
def convert_glove():
    raw = spark.read.text(f"{RAW}/glove.6B.100d.txt")   # text, oxi csv (simeia stixis)
    parts = F.split(F.col("value"), " ")
    (raw.select(
        parts.getItem(0).alias("word"),
        F.transform(F.slice(parts, 2, 100),
                    lambda x: x.try_cast("float")).alias("vec"))
     .write.mode("overwrite").parquet(f"{OUT}/glove"))


# --------------------------------------------------------------------- ACS
acs_schema = StructType([
    StructField("zcta", StringType()),                      # STRING: kratai to arxiko miden
    StructField("median_household_income", IntegerType()),
    StructField("population", IntegerType()),
])


def convert_acs():
    (spark.read.schema(acs_schema)
     .option("header", True)
     .option("delimiter", ";")
     .csv(f"{RAW}/acs_zcta.csv")
     .write.mode("overwrite").parquet(f"{OUT}/acs"))


timed("business", convert_business)
timed("user", convert_user)
timed("glove", convert_glove)
timed("acs", convert_acs)
timed("review", convert_review)

# Elegxos plithous grammwn (prepei na tairiazoun me ta wc -l)
for name in ["business", "review", "user", "glove", "acs"]:
    print(name, spark.read.parquet(f"{OUT}/{name}").count())

spark.stop()
