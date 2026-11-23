from pyspark.sql import SparkSession

spark = SparkSession.builder.appName('Q1 SQL').getOrCreate()

reviews = spark.read.parquet('/home/stavie/advdb/parquet/review')
reviews.createOrReplaceTempView('review')

# Kritikes 2015-2021 me toulaxiston 1 psifo useful + katigoria mikous
base = spark.sql('''
SELECT year, stars, useful,
       CASE WHEN length(text) < 250  THEN 'Short'
            WHEN length(text) < 750  THEN 'Medium'
            WHEN length(text) < 2000 THEN 'Long'
            ELSE 'Very long' END AS category
FROM review
WHERE year BETWEEN 2015 AND 2021 AND useful >= 1''')
base.createOrReplaceTempView('base')

# (a) ana katigoria, fthinousa seira mesou useful
q1a = spark.sql('''
SELECT category, COUNT(*) AS n,
       ROUND(AVG(stars), 3) AS avg_stars,
       ROUND(AVG(useful), 3) AS avg_useful
FROM base
GROUP BY category
ORDER BY avg_useful DESC''')
q1a.show()

# (b) ana etos, % twn kritikwn tou etous se kathe katigoria
q1b = spark.sql('''
SELECT year, category, n,
       ROUND(100 * n / SUM(n) OVER (PARTITION BY year), 2) AS pct
FROM (SELECT year, category, COUNT(*) AS n
      FROM base
      GROUP BY year, category)
ORDER BY year, category''')
q1b.show(30)

# Explain: to Scan parquet tou base deixnei PartitionFilters / PushedFilters / ReadSchema
print('===== explain base =====')
base.explain(mode='formatted')

spark.stop()
