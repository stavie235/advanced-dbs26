"""
Query 1 me SQL API: sygkrisi xronwn xwris / me cache.

Xrisi:
  spark-submit ... q1_sql_cache.py <mode> <rep> [wait]
    mode = nocache  -> xwris cache
           cache    -> CACHE LAZY TABLE base   (to filtrarismeno synolo)
           cacheall -> CACHE LAZY TABLE review (olos o pinakas, mazi me to text)
    rep  = arithmos epanalipsis (sto rep 1 typwnei apotelesmata + explain)
    wait = an dothei, perimenei 120 s prin to stop (gia tin kartela Storage sto :4040)
"""
import sys
import time

from pyspark.sql import SparkSession

MODE = sys.argv[1] if len(sys.argv) > 1 else 'nocache'
REP = int(sys.argv[2]) if len(sys.argv) > 2 else 1
WAIT = len(sys.argv) > 3 and sys.argv[3] == 'wait'

spark = SparkSession.builder.appName(f'Q1 SQL {MODE} rep{REP}').getOrCreate()

spark.read.parquet('/home/stavie/advdb/parquet/review').createOrReplaceTempView('review')

# LAZY: opws to df.cache(), gemizei sto prwto action. Xwris LAZY to CACHE TABLE einai eager.
if MODE == 'cacheall':
    spark.sql('CACHE LAZY TABLE review')

# Kritikes 2015-2021 me toulaxiston 1 psifo useful + katigoria mikous
spark.sql('''
CREATE OR REPLACE TEMP VIEW base AS
SELECT year, stars, useful,
       CASE WHEN length(text) < 250  THEN 'Short'
            WHEN length(text) < 750  THEN 'Medium'
            WHEN length(text) < 2000 THEN 'Long'
            ELSE 'Very long' END AS category
FROM review
WHERE year BETWEEN 2015 AND 2021 AND useful >= 1''')

if MODE == 'cache':
    spark.sql('CACHE LAZY TABLE base')

# (a) ana katigoria, fthinousa seira mesou useful
q1a = spark.sql('''
SELECT category, COUNT(*) AS n,
       ROUND(AVG(stars), 3) AS avg_stars,
       ROUND(AVG(useful), 3) AS avg_useful
FROM base
GROUP BY category
ORDER BY avg_useful DESC''')

# (b) ana etos, % twn kritikwn tou etous se kathe katigoria
q1b = spark.sql('''
SELECT year, category, n,
       ROUND(100 * n / SUM(n) OVER (PARTITION BY year), 2) AS pct
FROM (SELECT year, category, COUNT(*) AS n
      FROM base
      GROUP BY year, category)
ORDER BY year, category''')

# Xronos: (a) kai meta (b) diadoxika, to kathena me collect()
t0 = time.time()
rows_a = q1a.collect()
t1 = time.time()
rows_b = q1b.collect()
t2 = time.time()

print(f'RESULT api=sql mode={MODE} rep={REP} a={t1 - t0:.2f} b={t2 - t1:.2f} total={t2 - t0:.2f}')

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
    # To spark-submit den pernaei to stdin stin Python, opote oxi input(): apli paysi.
    print('Anoikse http://localhost:4040/storage/ (i efarmogi kleinei se 120 s)', flush=True)
    time.sleep(120)

spark.stop()
