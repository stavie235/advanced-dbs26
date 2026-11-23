from pyspark.sql import SparkSession, functions as F, Window

spark = SparkSession.builder.appName('Q1 DataFrame').getOrCreate()

reviews = spark.read.parquet('/home/stavie/advdb/parquet/review')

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

# (a) ana katigoria, fthinousa seira mesou useful
q1a = (base.groupBy('category')
    .agg(F.count('*').alias('n'),
         F.round(F.avg('stars'), 3).alias('avg_stars'),
         F.round(F.avg('useful'), 3).alias('avg_useful'))
    .orderBy(F.desc('avg_useful')))
q1a.show()

# (b) ana etos, % twn kritikwn tou etous se kathe katigoria
w = Window.partitionBy('year')
q1b = (base.groupBy('year', 'category')
    .agg(F.count('*').alias('n'))
    .withColumn('pct', F.round(100 * F.col('n') / F.sum('n').over(w), 2))
    .orderBy('year', 'category'))
q1b.show(30)

# Explain: to Scan parquet tou base deixnei PartitionFilters / PushedFilters / ReadSchema
print('===== explain base =====')
base.explain(mode='formatted')


spark.stop()
