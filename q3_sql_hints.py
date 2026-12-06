"""
Query 3 me SQL API kai hints (/*+ ... */) sto join review x user. MONO explain, xwris ektelesi.
Antistoixo tou q3_hints.py (DataFrame), gia na fanei oti ta hints sto SQL dinoun ta idia plana.

Xrisi:
  spark-submit ... q3_sql_hints.py
    Gia kathe hint (none, BROADCAST, MERGE, SHUFFLE_HASH, SHUFFLE_REPLICATE_NL) typwnei:
      - mia grammi JOINS me tous telestes join tou planou
      - to explain(mode='formatted')
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName('Q3 SQL hints explain').getOrCreate()

PQ = '/home/stavie/advdb/parquet'
spark.read.parquet(f'{PQ}/review').createOrReplaceTempView('review')
spark.read.parquet(f'{PQ}/user').createOrReplaceTempView('users')
spark.read.parquet(f'{PQ}/business').createOrReplaceTempView('business')

# Idio erwtima me to q3_sql.py. To hint {hint} mpainei MONO sto SELECT tou per_year,
# opote afora mono to review x user (u) kai oxi to anti-join tou (e).
QUERY = '''
WITH u AS (
    SELECT user_id,
           year(yelping_since) AS reg_year,
           split(regexp_replace(elite, '(^|,)20,20(,|$)', '$12020$2'), ',') AS elite_years
    FROM users
),
per_year AS (
    SELECT {hint} u.reg_year,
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
'''

HINTS = ['none', 'BROADCAST', 'MERGE', 'SHUFFLE_HASH', 'SHUFFLE_REPLICATE_NL']

for h in HINTS:
    hint = '' if h == 'none' else f'/*+ {h}(u) */'
    result = spark.sql(QUERY.format(hint=hint))

    # Synopsi: oi telestes join tou (arxikou) fysikou planou, me ti seira pou emfanizontai
    plan = result._jdf.queryExecution().executedPlan().toString()
    joins = [line.strip(' :+-') for line in plan.splitlines()
             if 'Join' in line or 'CartesianProduct' in line]
    print(f'JOINS hint={h}: ' + ' | '.join(joins))

    print(f'===== explain hint={h} =====')
    result.explain(mode='formatted')

spark.stop()
