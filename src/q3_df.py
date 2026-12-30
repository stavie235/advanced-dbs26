"""
Query 3 me DataFrame API.

Xrisi:
  spark-submit ... q3_df.py <rep>
    rep = arithmos epanalipsis (sto rep 1 typwnei apotelesmata + explain)
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F

REP = int(sys.argv[1]) if len(sys.argv) > 1 else 1

spark = SparkSession.builder.appName(f'Q3 DataFrame rep{REP}').getOrCreate()

PQ = '/home/stavie/advdb/parquet'
reviews = spark.read.parquet(f'{PQ}/review')
users = spark.read.parquet(f'{PQ}/user')
business = spark.read.parquet(f'{PQ}/business')

# Xristes: etos eggrafis + eti elite san pinakas.
# To 2020 einai panta grammeno "20,20" (Tip 3) -> to diorthwnoume prin to split.
u = users.select(
    'user_id',
    F.year('yelping_since').alias('reg_year'),
    F.split(F.regexp_replace('elite', r'(^|,)20,20(,|$)', '$12020$2'), ',').alias('elite_years'))

r = reviews.select('user_id', 'business_id', 'stars', 'year')
b = business.select('business_id', F.col('stars').alias('b_stars'))

# review x user x business
rv = (r.join(u, 'user_id')
       .join(b, 'business_id')
       .withColumn('is_elite', F.array_contains('elite_years', F.col('year').cast('string'))))

# (a)-(d) ana etos eggrafis
per_year = (rv.groupBy('reg_year')
    .agg(F.count('*').alias('n_reviews'),
         F.avg('stars').alias('avg_stars'),
         F.avg(F.col('stars') - F.col('b_stars')).alias('avg_strictness'),
         F.avg(F.when(F.col('is_elite'), 100).otherwise(0)).alias('pct_elite')))

# (e) xristes xwris kamia kritiki: anti-join user |> review
no_reviews = (u.join(r.select('user_id'), 'user_id', 'left_anti')
    .groupBy('reg_year')
    .agg(F.count('*').alias('n_users_no_reviews')))

result = (per_year.join(no_reviews, 'reg_year', 'full')
    .fillna(0, subset=['n_reviews', 'n_users_no_reviews'])
    .select('reg_year', 'n_reviews',
            F.round('avg_stars', 3).alias('avg_stars'),
            F.round('avg_strictness', 3).alias('avg_strictness'),
            F.round('pct_elite', 2).alias('pct_elite'),
            'n_users_no_reviews')
    .orderBy('reg_year'))

t0 = time.time()
rows = result.collect()
t1 = time.time()

print(f'RESULT api=df rep={REP} seconds={t1 - t0:.2f}')

if REP == 1:
    for row in rows:
        print(row)
    print('===== explain =====')
    result.explain(mode='formatted')

spark.stop()
