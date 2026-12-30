"""
Query 2 me SQL API (top 3 ana politeia me row_number() se ypoerwtima).

Xrisi:
  spark-submit ... q2_sql.py <rep>
    rep = arithmos epanalipsis (sto rep 1 typwnei apotelesmata + explain)
"""
import sys
import time

from pyspark.sql import SparkSession

REP = int(sys.argv[1]) if len(sys.argv) > 1 else 1

spark = SparkSession.builder.appName(f'Q2 SQL rep{REP}').getOrCreate()

spark.read.parquet('/home/stavie/advdb/parquet/business').createOrReplaceTempView('business')
spark.read.parquet('/home/stavie/advdb/parquet/review').createOrReplaceTempView('review')

top3 = spark.sql('''
WITH big_states AS (
    -- Politeies me toulaxiston 1000 epixeiriseis
    SELECT state
    FROM business
    GROUP BY state
    HAVING COUNT(*) >= 1000
),
bus_cat AS (
    -- Mia grammi ana (epixeirisi, katigoria) - Tip 1
    SELECT b.business_id, b.state,
           explode(split(b.categories, ', ')) AS category
    FROM business b JOIN big_states s ON b.state = s.state
),
stats AS (
    -- Statistika ana (politeia, katigoria), mono me >= 500 kritikes
    SELECT c.state, c.category,
           COUNT(*) AS n,
           AVG(r.stars) AS avg_stars,
           AVG(CASE WHEN r.stars = 5 THEN 100 ELSE 0 END) AS pct_5
    FROM review r JOIN bus_cat c ON r.business_id = c.business_id
    GROUP BY c.state, c.category
    HAVING COUNT(*) >= 500
)
SELECT state, rn, category, n,
       ROUND(avg_stars, 2) AS avg_stars,
       ROUND(pct_5, 1) AS pct_5
FROM (
    -- Top 3 ana politeia: fthinousa mesi vathmologia, se isovathmia perissoteres kritikes
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY state
                              ORDER BY avg_stars DESC, n DESC, category) AS rn
    FROM stats
)
WHERE rn <= 3
ORDER BY state, rn
''')

t0 = time.time()
rows = top3.collect()
t1 = time.time()

print(f'RESULT api=sql rep={REP} seconds={t1 - t0:.2f}')

if REP == 1:
    for r in rows:
        print(r)
    print('===== explain =====')
    top3.explain(mode='formatted')

spark.stop()
