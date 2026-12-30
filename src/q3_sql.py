"""
Query 3 me SQL API.

Xrisi:
  spark-submit ... q3_sql.py <rep>
    rep = arithmos epanalipsis (sto rep 1 typwnei apotelesmata + explain)
"""
import sys
import time

from pyspark.sql import SparkSession

REP = int(sys.argv[1]) if len(sys.argv) > 1 else 1

spark = SparkSession.builder.appName(f'Q3 SQL rep{REP}').getOrCreate()

PQ = '/home/stavie/advdb/parquet'
spark.read.parquet(f'{PQ}/review').createOrReplaceTempView('review')
spark.read.parquet(f'{PQ}/user').createOrReplaceTempView('users')
spark.read.parquet(f'{PQ}/business').createOrReplaceTempView('business')

result = spark.sql('''
WITH u AS (
    -- Etos eggrafis + eti elite san pinakas. To 2020 einai grammeno "20,20" (Tip 3).
    SELECT user_id,
           year(yelping_since) AS reg_year,
           split(regexp_replace(elite, '(^|,)20,20(,|$)', '$12020$2'), ',') AS elite_years
    FROM users
),
per_year AS (
    -- (a)-(d): review x user x business
    SELECT u.reg_year,
           COUNT(*)                                                    AS n_reviews,
           AVG(r.stars)                                                AS avg_stars,
           AVG(r.stars - b.stars)                                      AS avg_strictness,
           AVG(CASE WHEN array_contains(u.elite_years, CAST(r.year AS STRING))
                    THEN 100 ELSE 0 END)                               AS pct_elite
    FROM review r
    JOIN u        ON r.user_id = u.user_id
    JOIN business b ON r.business_id = b.business_id
    GROUP BY u.reg_year
),
no_reviews AS (
    -- (e): xristes xwris kamia kritiki (anti-join)
    SELECT u.reg_year, COUNT(*) AS n_users_no_reviews
    FROM u LEFT ANTI JOIN review r ON u.user_id = r.user_id
    GROUP BY u.reg_year
)
SELECT coalesce(p.reg_year, n.reg_year)        AS reg_year,
       coalesce(p.n_reviews, 0)                AS n_reviews,
       ROUND(p.avg_stars, 3)                   AS avg_stars,
       ROUND(p.avg_strictness, 3)              AS avg_strictness,
       ROUND(p.pct_elite, 2)                   AS pct_elite,
       coalesce(n.n_users_no_reviews, 0)       AS n_users_no_reviews
FROM per_year p FULL OUTER JOIN no_reviews n ON p.reg_year = n.reg_year
ORDER BY reg_year
''')

t0 = time.time()
rows = result.collect()
t1 = time.time()

print(f'RESULT api=sql rep={REP} seconds={t1 - t0:.2f}')

if REP == 1:
    for row in rows:
        print(row)
    print('===== explain =====')
    result.explain(mode='formatted')

spark.stop()
