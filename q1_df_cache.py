"""
Query 1 me DataFrame API: sygkrisi xronwn xwris / me cache().

Xrisi:
  spark-submit ... q1_df_cache.py <mode> <rep> [wait]
    mode = nocache  -> xwris cache
           cache    -> cache() tou filtrarismenou synolou (base)
           cacheall -> cache() olou tou pinaka review (mazi me to text)
    rep  = arithmos epanalipsis (sto rep 1 typwnei apotelesmata + explain)
    wait = an dothei, perimenei Enter prin to stop (gia tin kartela Storage sto :4040)
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F, Window

MODE = sys.argv[1] if len(sys.argv) > 1 else 'nocache'
REP = int(sys.argv[2]) if len(sys.argv) > 2 else 1
WAIT = len(sys.argv) > 3 and sys.argv[3] == 'wait'

spark = SparkSession.builder.appName(f'Q1 DataFrame {MODE} rep{REP}').getOrCreate()

reviews = spark.read.parquet('/home/stavie/advdb/parquet/review')
if MODE == 'cacheall':
    reviews = reviews.cache()

# Kritikes 2015-2021 me toulaxiston 1 psifo useful + katigoria mikous
base = (reviews
    .where(F.col('year').between(2015, 2021))
    .where(F.col('useful') >= 1)
    .withColumn('len', F.length('text'))
    .withColumn('category', F.when(F.col('len') < 250, 'Short')
        .when(F.col('len') < 750, 'Medium')
        .when(F.col('len') < 2000, 'Long')
        .otherwise('Very long'))
    .select('year', 'stars', 'useful', 'category'))
if MODE == 'cache':
    base = base.cache()   # lazy: gemizei sto prwto action, dld mesa sto (a)

# (a) ana katigoria, fthinousa seira mesou useful
q1a = (base.groupBy('category')
    .agg(F.count('*').alias('n'),
         F.round(F.avg('stars'), 3).alias('avg_stars'),
         F.round(F.avg('useful'), 3).alias('avg_useful'))
    .orderBy(F.desc('avg_useful')))

# (b) ana etos, % twn kritikwn tou etous se kathe katigoria
w = Window.partitionBy('year')
q1b = (base.groupBy('year', 'category')
    .agg(F.count('*').alias('n'))
    .withColumn('pct', F.round(100 * F.col('n') / F.sum('n').over(w), 2))
    .orderBy('year', 'category'))

# Xronos: (a) kai meta (b) diadoxika, to kathena me collect()
t0 = time.time()
rows_a = q1a.collect()
t1 = time.time()
rows_b = q1b.collect()
t2 = time.time()

print(f'RESULT mode={MODE} rep={REP} a={t1 - t0:.2f} b={t2 - t1:.2f} total={t2 - t0:.2f}')

if REP == 1:
    print('===== (a) =====')
    for r in rows_a:
        print(r)
    print('===== (b) =====')
    for r in rows_b:
        print(r)
    # Me cache, edw fainetai InMemoryTableScan anti gia Scan parquet
    print('===== explain (b) =====')
    q1b.explain(mode='formatted')

if WAIT:
    input('Anoikse http://localhost:4040/storage/ kai pata Enter gia termatismo...')

spark.stop()
