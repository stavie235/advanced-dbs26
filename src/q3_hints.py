"""
Query 3 (DataFrame) me hint sto join review x user.

Xrisi:
  spark-submit ... q3_hints.py <hint> <aqe> <rep> [explain|sample]
    hint = none | broadcast | merge | shuffle_hash | shuffle_replicate_nl
           (efarmozetai sto review x user, stin pleura tou user)
    aqe  = on | off
    rep  = arithmos epanalipsis (sto rep 1 typwnei apotelesmata + explain)
    explain -> mono explain, xwris ektelesi (gia to SHUFFLE_REPLICATE_NL)
    sample  -> ektelesi se deigma 0,1% tou review kai tou user
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F

HINT = sys.argv[1] if len(sys.argv) > 1 else 'none'
AQE = sys.argv[2] if len(sys.argv) > 2 else 'on'
REP = int(sys.argv[3]) if len(sys.argv) > 3 else 1
EXTRA = sys.argv[4] if len(sys.argv) > 4 else ''

spark = (SparkSession.builder
    .appName(f'Q3 hint={HINT} aqe={AQE} rep{REP} {EXTRA}'.strip())
    .config('spark.sql.adaptive.enabled', 'true' if AQE == 'on' else 'false')
    .getOrCreate())

PQ = '/home/stavie/advdb/parquet'
reviews = spark.read.parquet(f'{PQ}/review')
users = spark.read.parquet(f'{PQ}/user')
business = spark.read.parquet(f'{PQ}/business')

if EXTRA == 'sample':
    reviews = reviews.sample(fraction=0.001, seed=42)
    users = users.sample(fraction=0.001, seed=42)

u = users.select(
    'user_id',
    F.year('yelping_since').alias('reg_year'),
    F.split(F.regexp_replace('elite', r'(^|,)20,20(,|$)', '$12020$2'), ',').alias('elite_years'))

r = reviews.select('user_id', 'business_id', 'stars', 'year')
b = business.select('business_id', F.col('stars').alias('b_stars'))

# To hint mpainei MONO sto review x user (stin pleura tou user)
u_hinted = u if HINT == 'none' else u.hint(HINT)

rv = (r.join(u_hinted, 'user_id')
       .join(b, 'business_id')
       .withColumn('is_elite', F.array_contains('elite_years', F.col('year').cast('string'))))

per_year = (rv.groupBy('reg_year')
    .agg(F.count('*').alias('n_reviews'),
         F.avg('stars').alias('avg_stars'),
         F.avg(F.col('stars') - F.col('b_stars')).alias('avg_strictness'),
         F.avg(F.when(F.col('is_elite'), 100).otherwise(0)).alias('pct_elite')))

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

if EXTRA == 'explain':
    # Mono to plano, xwris ektelesi
    print(f'===== explain hint={HINT} aqe={AQE} =====')
    result.explain(mode='formatted')
    spark.stop()
    sys.exit(0)

t0 = time.time()
rows = result.collect()
t1 = time.time()

print(f'RESULT hint={HINT} aqe={AQE} rep={REP} {EXTRA} seconds={t1 - t0:.2f}'.replace('  ', ' '))

if REP == 1:
    for row in rows:
        print(row)
    print(f'===== explain hint={HINT} aqe={AQE} =====')
    result.explain(mode='formatted')

spark.stop()
