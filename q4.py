"""
Query 4: 5 plisiesteroi geitones (haversine) twn anoixtwn estiatoriwn tis PA.

Xrisi:
  spark-submit ... q4.py <version> <rep> [label]
    version = a  -> xwris NEAREST BY (self-join + row_number)
              b  -> me NEAREST BY
    rep     = arithmos epanalipsis (sto rep 1 typwnei apotelesmata + explain)
    label   = proairetiko, mpainei sto onoma tis efarmogis (p.x. "2x1core")
"""
import sys
import time

from pyspark.sql import SparkSession

VERSION = sys.argv[1] if len(sys.argv) > 1 else 'a'
REP = int(sys.argv[2]) if len(sys.argv) > 2 else 1
LABEL = sys.argv[3] if len(sys.argv) > 3 else ''

spark = SparkSession.builder.appName(f'Q4{VERSION} {LABEL} rep{REP}'.replace('  ', ' ')).getOrCreate()

spark.read.parquet('/home/stavie/advdb/parquet/business').createOrReplaceTempView('business')

# Anoixta estiatoria tis PA (to "Restaurants" san oloklhro stoixeio tis listas)
spark.sql("""
CREATE OR REPLACE TEMP VIEW r AS
SELECT business_id, postal_code, stars, latitude, longitude
FROM business
WHERE state = 'PA' AND is_open = 1
  AND array_contains(split(categories, ', '), 'Restaurants')""")

# Apostasi haversine se km (Tip 4), R = 6371
HAVERSINE = """
2 * 6371 * asin(sqrt(
    pow(sin(radians(t.latitude - q.latitude) / 2), 2) +
    cos(radians(q.latitude)) * cos(radians(t.latitude)) *
    pow(sin(radians(t.longitude - q.longitude) / 2), 2)))"""

if VERSION == 'a':
    # (a) Xwris NEAREST BY: ola ta zevgi (q, t) me q != t, kai top-5 ana q me row_number
    knn = spark.sql(f"""
    SELECT business_id, postal_code, stars, nn_stars, dist
    FROM (
        SELECT q.business_id, q.postal_code, q.stars,
               t.stars AS nn_stars,
               {HAVERSINE} AS dist,
               ROW_NUMBER() OVER (PARTITION BY q.business_id
                                  ORDER BY {HAVERSINE}, t.business_id) AS rn
        FROM r q JOIN r t ON q.business_id <> t.business_id
    )
    WHERE rn <= 5""")
elif VERSION == 'b':
    # (b) Me NEAREST BY: 6 geitones (mazi me ton eauto), meta afairoume ton eauto (Tip 5).
    # Estiatoria me IDIES syntetagmenes (food courts) -> o eautos mporei na min einai stous 6,
    # opote kratame rita tous 5 prwtous (idio tie-break me tin (a)).
    knn = spark.sql(f"""
    SELECT business_id, postal_code, stars, nn_stars, dist
    FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY business_id ORDER BY dist, nn_id) AS rn
        FROM (
            SELECT q.business_id, q.postal_code, q.stars,
                   t.business_id AS nn_id, t.stars AS nn_stars,
                   {HAVERSINE} AS dist
            FROM r q JOIN r t
              EXACT NEAREST 6 BY DISTANCE {HAVERSINE}
        )
        WHERE nn_id <> business_id
    )
    WHERE rn <= 5""")
else:
    raise ValueError(f'agnwsti ekdoxi: {VERSION}')

knn.createOrReplaceTempView('knn')

# Ana estiatorio: mesi apostasi kai mesi vathmologia twn 5 geitonwn
spark.sql("""
CREATE OR REPLACE TEMP VIEW per_rest AS
SELECT business_id, postal_code, stars,
       AVG(dist) AS avg_nn_dist, AVG(nn_stars) AS avg_nn_stars, COUNT(*) AS k
FROM knn
GROUP BY business_id, postal_code, stars""")

# Ana tachydromiko kwdiko, fthinousa seira plithous estiatoriwn
per_postal = spark.sql("""
SELECT postal_code,
       COUNT(*)                     AS n_restaurants,
       ROUND(AVG(avg_nn_dist), 3)   AS avg_nn_distance_km,
       ROUND(AVG(stars), 2)         AS avg_stars,
       ROUND(AVG(avg_nn_stars), 2)  AS avg_nn_stars
FROM per_rest
GROUP BY postal_code
ORDER BY n_restaurants DESC, postal_code""")

# Pearson: vathmologia estiatoriou vs mesi vathmologia twn 5 geitonwn tou
pearson = spark.sql("""
SELECT COUNT(*) AS n, corr(stars, avg_nn_stars) AS pearson,
       MIN(k) AS min_k, MAX(k) AS max_k
FROM per_rest""")

t0 = time.time()
rows = per_postal.collect()
t1 = time.time()
corr_row = pearson.collect()[0]
t2 = time.time()

print(f'RESULT version={VERSION} {LABEL} rep={REP} per_postal={t1 - t0:.2f} '
      f'pearson={t2 - t1:.2f}'.replace('  ', ' '))
print(f'PEARSON n={corr_row.n} r={corr_row.pearson:.4f} k_min={corr_row.min_k} k_max={corr_row.max_k}')

if REP == 1:
    print('===== per postal_code (top 20) =====')
    for row in rows[:20]:
        print(row)
    print(f'... {len(rows)} postal codes')
    print(f'===== explain ({VERSION}) =====')
    per_postal.explain(mode='formatted')

spark.stop()
