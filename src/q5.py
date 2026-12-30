"""
Query 5: eisodima (ACS) vs estiatoria ana tachydromiko kwdiko (>= 20 anoixta estiatoria).
  (a) estiatoria ana 1.000 katoikous
  (b) mesi katigoria timis (attributes.RestaurantsPriceRange2, 1-4)
  (c) mesos evdomadiaios xronos leitourgias se wres (hours)
  (d) mesi vathmologia kritikwn 2017-2019
Syschetisi (Pearson) tou diamesou eisodimatos me kathe ena apo ta (a)-(d):
  se olous tous kwdikous, stous 10 me to ypsilotero kai stous 10 me to xamilotero eisodima
  (se isovathmia proigeitai to mikrotero zcta).

Xrisi:
  spark-submit ... q5.py <rep> [label]
    rep   = arithmos epanalipsis (sto rep 1 typwnei apotelesmata, explain kai metrikes eksairesewn)
    label = p.x. "1x4core", mpainei sto onoma tis efarmogis
"""
import sys
import time

from pyspark.sql import SparkSession

REP = int(sys.argv[1]) if len(sys.argv) > 1 else 1
LABEL = sys.argv[2] if len(sys.argv) > 2 else ''

spark = SparkSession.builder.appName(f'Q5 {LABEL} rep{REP}'.replace('  ', ' ')).getOrCreate()

PQ = '/home/stavie/advdb/parquet'
spark.read.parquet(f'{PQ}/business').createOrReplaceTempView('business')
spark.read.parquet(f'{PQ}/review').createOrReplaceTempView('review')
spark.read.parquet(f'{PQ}/acs').createOrReplaceTempView('acs')

# Anoixta estiatoria (idios orismos me to Q4)
spark.sql("""
CREATE OR REPLACE TEMP VIEW r_all AS
SELECT business_id, postal_code, attributes, hours
FROM business
WHERE is_open = 1
  AND array_contains(split(categories, ', '), 'Restaurants')""")

# Mono 5psifioi kwdikoi (Tip 6): oi kanadikoi / ellipeis den antistoixizontai se ZCTA
spark.sql("""
CREATE OR REPLACE TEMP VIEW r AS
SELECT * FROM r_all WHERE postal_code RLIKE '^[0-9]{5}$'""")

# Egkyres grammes ACS: oxi arnitikoi eidikoi kwdikoi, oxi plithysmos 0 (Tip 6).
# To 250001 (top-coded) einai egkyro kai to kratame.
spark.sql("""
CREATE OR REPLACE TEMP VIEW acs_ok AS
SELECT zcta, median_household_income AS income, population
FROM acs
WHERE median_household_income >= 0 AND population > 0""")

# (c) Evdomadiaies wres ana estiatorio: variant_explode panw sto hours (Tip 7).
# "H:M-H:M"; an kleisimo <= anoigma, to kleisimo einai tin epomeni mera (=> "0:0-0:0" = 24 wres).
spark.sql("""
CREATE OR REPLACE TEMP VIEW hrs AS
SELECT business_id, SUM(dur_h) AS weekly_hours
FROM (
    SELECT business_id,
           (CASE WHEN c_min <= o_min THEN c_min + 1440 ELSE c_min END - o_min) / 60.0 AS dur_h
    FROM (
        SELECT business_id,
               try_cast(split_part(op, ':', 1) AS INT) * 60 + try_cast(split_part(op, ':', 2) AS INT) AS o_min,
               try_cast(split_part(cl, ':', 1) AS INT) * 60 + try_cast(split_part(cl, ':', 2) AS INT) AS c_min
        FROM (
            SELECT r.business_id,
                   split_part(variant_get(e.value, '$', 'string'), '-', 1) AS op,
                   split_part(variant_get(e.value, '$', 'string'), '-', 2) AS cl
            FROM r, LATERAL variant_explode(parse_json(r.hours)) AS e
        )
    )
)
GROUP BY business_id""")

# (a)-(c) ana kwdiko. (b): "None" -> NULL me try_cast (ANSI mode, Tip 8).
spark.sql("""
CREATE OR REPLACE TEMP VIEW zip_rest AS
SELECT r.postal_code,
       COUNT(*) AS n_restaurants,
       AVG(try_cast(try_variant_get(parse_json(r.attributes), '$.RestaurantsPriceRange2', 'string') AS INT))
           AS avg_price,
       AVG(h.weekly_hours) AS avg_weekly_hours
FROM r LEFT JOIN hrs h ON r.business_id = h.business_id
GROUP BY r.postal_code
HAVING COUNT(*) >= 20""")

# (d) Kritikes 2017-2019 (partition pruning sto year) gia ta estiatoria twn kwdikwn
spark.sql("""
CREATE OR REPLACE TEMP VIEW zip_rev AS
SELECT r.postal_code, AVG(v.stars) AS avg_review_stars, COUNT(*) AS n_reviews
FROM review v JOIN r ON v.business_id = r.business_id
WHERE v.year BETWEEN 2017 AND 2019
GROUP BY r.postal_code""")

per_zip = spark.sql("""
SELECT z.postal_code AS zcta,
       a.income,
       a.population,
       z.n_restaurants,
       1000.0 * z.n_restaurants / a.population AS density_per_1k,
       z.avg_price,
       z.avg_weekly_hours,
       v.avg_review_stars,
       v.n_reviews
FROM zip_rest z
JOIN acs_ok a ON z.postal_code = a.zcta
LEFT JOIN zip_rev v ON z.postal_code = v.postal_code""")
per_zip.createOrReplaceTempView('per_zip')

# Syschetiseis: oloi / top-10 / bottom-10 eisodima (isovathmia -> mikrotero zcta)
CORR_COLS = """
COUNT(*) AS n,
corr(income, density_per_1k)   AS r_density,
corr(income, avg_price)        AS r_price,
corr(income, avg_weekly_hours) AS r_hours,
corr(income, avg_review_stars) AS r_stars"""

corrs = spark.sql(f"""
SELECT 'all' AS grp, {CORR_COLS} FROM per_zip
UNION ALL
SELECT 'top10' AS grp, {CORR_COLS}
FROM (SELECT * FROM per_zip ORDER BY income DESC, zcta ASC LIMIT 10)
UNION ALL
SELECT 'bottom10' AS grp, {CORR_COLS}
FROM (SELECT * FROM per_zip ORDER BY income ASC, zcta ASC LIMIT 10)""")

t0 = time.time()
rows = spark.sql('SELECT * FROM per_zip ORDER BY income DESC, zcta ASC').collect()
t1 = time.time()
corr_rows = corrs.collect()
t2 = time.time()

print(f'RESULT {LABEL} rep={REP} per_zip={t1 - t0:.2f} corr={t2 - t1:.2f} '
      f'total={t2 - t0:.2f}'.replace('  ', ' '))
def fmt(x):
    return 'NULL' if x is None else f'{x:.4f}'


for c in corr_rows:
    print(f'CORR {c.grp:8s} n={c.n} density={fmt(c.r_density)} price={fmt(c.r_price)} '
          f'hours={fmt(c.r_hours)} stars={fmt(c.r_stars)}')

if REP == 1:
    def show(title, sql):
        print(f'===== {title} =====')
        for row in spark.sql(sql).collect():
            print(row)

    print(f'===== per zcta ({len(rows)} kwdikoi, fthinon eisodima) =====')
    for row in rows:
        print(row)

    # ------------------------------------------------ metrikes eksairesewn (Tip 6)
    show('estiatoria: synolo / mi 5psifios kwdikos / 5psifios xwris ACS / me egkyro ACS', """
    SELECT COUNT(*) AS open_restaurants,
           SUM(CASE WHEN postal_code RLIKE '^[0-9]{5}$' THEN 0 ELSE 1 END) AS not_5digit,
           SUM(CASE WHEN postal_code RLIKE '^[0-9]{5}$' AND a.zcta IS NULL THEN 1 ELSE 0 END) AS no_acs_row,
           SUM(CASE WHEN a.zcta IS NOT NULL
                     AND (a.median_household_income < 0 OR a.population <= 0) THEN 1 ELSE 0 END) AS acs_special,
           SUM(CASE WHEN a.median_household_income >= 0 AND a.population > 0 THEN 1 ELSE 0 END) AS acs_ok
    FROM r_all LEFT JOIN acs a ON r_all.postal_code = a.zcta""")

    show('kwdikoi me >= 20 estiatoria: xwris ACS / eidikoi kwdikoi ACS / egkyroi / me 250001', """
    SELECT COUNT(*) AS zips_ge20,
           SUM(CASE WHEN a.zcta IS NULL THEN 1 ELSE 0 END) AS no_acs_row,
           SUM(CASE WHEN a.median_household_income < 0 THEN 1 ELSE 0 END) AS neg_income,
           SUM(CASE WHEN a.population < 0 THEN 1 ELSE 0 END) AS neg_population,
           SUM(CASE WHEN a.population = 0 THEN 1 ELSE 0 END) AS zero_population,
           SUM(CASE WHEN a.median_household_income >= 0 AND a.population > 0 THEN 1 ELSE 0 END) AS valid,
           SUM(CASE WHEN a.median_household_income = 250001 AND a.population > 0 THEN 1 ELSE 0 END) AS income_250001
    FROM zip_rest z LEFT JOIN acs a ON z.postal_code = a.zcta""")

    show('olo to ACS: grammes / arnitiko eisodima / arnitikos plithysmos / plithysmos 0 / 250001', """
    SELECT COUNT(*) AS n_rows,
           SUM(CASE WHEN median_household_income < 0 THEN 1 ELSE 0 END) AS neg_income,
           SUM(CASE WHEN population < 0 THEN 1 ELSE 0 END) AS neg_population,
           SUM(CASE WHEN population = 0 THEN 1 ELSE 0 END) AS zero_population,
           SUM(CASE WHEN median_household_income = 250001 THEN 1 ELSE 0 END) AS income_250001,
           SUM(CASE WHEN median_household_income = 2499 THEN 1 ELSE 0 END) AS income_2499
    FROM acs""")

    show('eidikoi kwdikoi eisodimatos sto ACS', """
    SELECT median_household_income, COUNT(*) AS n FROM acs
    WHERE median_household_income < 0 GROUP BY 1 ORDER BY 1""")

    show('top-10 eisodima', """
    SELECT zcta, income, n_restaurants FROM per_zip ORDER BY income DESC, zcta ASC LIMIT 10""")
    show('bottom-10 eisodima', """
    SELECT zcta, income, n_restaurants FROM per_zip ORDER BY income ASC, zcta ASC LIMIT 10""")

    # ------------------------------------------------ VARIANT (Tip 7): schema_of_variant_agg
    show('schema_of_variant_agg(hours)', """
    SELECT schema_of_variant_agg(parse_json(hours)) AS s FROM r""")
    show('timi RestaurantsPriceRange2 (string mesa sto variant)', """
    SELECT try_variant_get(parse_json(attributes), '$.RestaurantsPriceRange2', 'string') AS v,
           COUNT(*) AS n
    FROM r GROUP BY 1 ORDER BY 1""")

    # Partition pruning: fainetai sto explain (PartitionFilters sto scan tou review)
    # kai sto Spark UI (metriki "number of partitions read" tou Scan parquet).
    # To inputFiles() den xrisimevei edw: epistrefei ola ta arxeia tou pinaka, agnoei ta filtra.
    print('===== explain per_zip =====')
    per_zip.explain(mode='formatted')
    print('===== explain corrs =====')
    corrs.explain(mode='formatted')

spark.stop()
