"""
Query 2 me DataFrame API.

Xrisi:
  spark-submit ... q2_df.py <rep>
    rep = arithmos epanalipsis (sto rep 1 typwnei apotelesmata + explain)
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F, Window

REP = int(sys.argv[1]) if len(sys.argv) > 1 else 1

spark = SparkSession.builder.appName(f'Q2 DataFrame rep{REP}').getOrCreate()

business = spark.read.parquet('/home/stavie/advdb/parquet/business')
reviews = spark.read.parquet('/home/stavie/advdb/parquet/review')

# Politeies me toulaxiston 1000 epixeiriseis
big_states = (business.groupBy('state')
    .agg(F.count('*').alias('n_business'))
    .where(F.col('n_business') >= 1000)
    .select('state'))

# Mia grammi ana (epixeirisi, katigoria) - Tip 1: i kritiki metraei se oles tis katigories
bus_cat = (business.join(big_states, 'state')
    .select('business_id', 'state',
            F.explode(F.split('categories', ', ')).alias('category')))

# Kritikes x katigories, statistika ana (politeia, katigoria), mono me >= 500 kritikes
stats = (reviews.select('business_id', 'stars')
    .join(bus_cat, 'business_id')
    .groupBy('state', 'category')
    .agg(F.count('*').alias('n'),
         F.avg('stars').alias('avg_stars'),
         F.avg(F.when(F.col('stars') == 5, 100).otherwise(0)).alias('pct_5'))
    .where(F.col('n') >= 500))

# Top 3 ana politeia: fthinousa mesi vathmologia, se isovathmia perissoteres kritikes
w = Window.partitionBy('state').orderBy(F.desc('avg_stars'), F.desc('n'), 'category')
top3 = (stats.withColumn('rn', F.row_number().over(w))
    .where(F.col('rn') <= 3)
    .select('state', 'rn', 'category', 'n',
            F.round('avg_stars', 2).alias('avg_stars'),
            F.round('pct_5', 1).alias('pct_5'))
    .orderBy('state', 'rn'))

t0 = time.time()
rows = top3.collect()
t1 = time.time()

print(f'RESULT api=df rep={REP} seconds={t1 - t0:.2f}')

if REP == 1:
    for r in rows:
        print(r)
    print('===== explain =====')
    top3.explain(mode='formatted')

spark.stop()
