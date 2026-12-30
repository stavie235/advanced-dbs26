"""
Query 6 me SQL API: GloVe, vector_cosine_similarity, vector_avg, NEAREST BY.

Xrisi:
  spark-submit ... q6.py <rep>
    rep = arithmos epanalipsis (sto rep 1 typwnei apotelesmata + explain)
"""
import sys
import time

from pyspark.sql import SparkSession

REP = int(sys.argv[1]) if len(sys.argv) > 1 else 1

spark = SparkSession.builder.appName(f'Q6 rep{REP}').getOrCreate()

PQ = '/home/stavie/advdb/parquet'
spark.read.parquet(f'{PQ}/glove').createOrReplaceTempView('glove')
spark.read.parquet(f'{PQ}/business').createOrReplaceTempView('business')

# Oi 5 lekseis tou (a)
spark.sql("""
CREATE OR REPLACE TEMP VIEW q AS
SELECT word, vec FROM glove
WHERE word IN ('pizza', 'sushi', 'coffee', 'vegan', 'museum')""")

# ---------------------------------------------------------------- (a)
# 11 plisiesteres (mazi me ton eauto tis), meta afairoume ton eauto -> 10 (Tip 5)
q6a = spark.sql("""
SELECT word, rank, neighbor, ROUND(similarity, 4) AS similarity
FROM (
    SELECT word, neighbor, similarity,
           ROW_NUMBER() OVER (PARTITION BY word ORDER BY similarity DESC) AS rank
    FROM (
        SELECT q.word AS word, t.word AS neighbor,
               vector_cosine_similarity(q.vec, t.vec) AS similarity
        FROM q JOIN glove t
          EXACT NEAREST 11 BY SIMILARITY vector_cosine_similarity(q.vec, t.vec)
    )
    WHERE neighbor <> word
)
WHERE rank <= 10
ORDER BY word, rank""")

# Idio gia MIA leksi (pizza) xwris NEAREST BY: ORDER BY ... LIMIT
q6a_limit = spark.sql("""
SELECT t.word AS neighbor,
       ROUND(vector_cosine_similarity(p.vec, t.vec), 4) AS similarity
FROM (SELECT vec FROM glove WHERE word = 'pizza') p
CROSS JOIN glove t
WHERE t.word <> 'pizza'
ORDER BY vector_cosine_similarity(p.vec, t.vec) DESC
LIMIT 10""")

# ---------------------------------------------------------------- (b)
# Katigories kai plithos epixeirisewn ana katigoria
spark.sql("""
CREATE OR REPLACE TEMP VIEW categories AS
SELECT category, COUNT(DISTINCT business_id) AS n_business
FROM (SELECT business_id, explode(split(categories, ', ')) AS category FROM business)
GROUP BY category""")

# Lekseis kathe katigorias: peza, split stous mi alfavitikous xaraktires (Tip 9)
spark.sql("""
CREATE OR REPLACE TEMP VIEW cat_words AS
SELECT category, w AS word
FROM (SELECT category, explode(split(lower(category), '[^a-z]+')) AS w FROM categories)
WHERE w <> ''""")

# Dianysma katigorias = mesos oros twn leksewn pou yparxoun sto GloVe
# (oi lekseis pou den yparxoun agnoountai: to inner join tis petaei)
spark.sql("""
CREATE OR REPLACE TEMP VIEW cat_vec AS
SELECT c.category, c.n_business, vector_avg(g.vec) AS vec
FROM cat_words w
JOIN glove g      ON w.word = g.word
JOIN categories c ON w.category = c.category
GROUP BY c.category, c.n_business""")

# 5 plisiesteres katigories gia kathe leksi tou (a)
q6b = spark.sql("""
SELECT word, rank, category, n_business, ROUND(similarity, 4) AS similarity
FROM (
    SELECT word, category, n_business, similarity,
           ROW_NUMBER() OVER (PARTITION BY word ORDER BY similarity DESC) AS rank
    FROM (
        SELECT q.word AS word, c.category, c.n_business,
               vector_cosine_similarity(q.vec, c.vec) AS similarity
        FROM q JOIN cat_vec c
          EXACT NEAREST 5 BY SIMILARITY vector_cosine_similarity(q.vec, c.vec)
    )
)
ORDER BY word, rank""")

# Katigories xwris dianysma (kamia leksi tous den yparxei sto GloVe)
no_vec = spark.sql("""
SELECT COUNT(*) AS n_categories,
       SUM(CASE WHEN v.category IS NULL THEN 1 ELSE 0 END) AS n_without_vector
FROM categories c LEFT JOIN cat_vec v ON c.category = v.category""")

no_vec_list = spark.sql("""
SELECT c.category, c.n_business
FROM categories c LEFT ANTI JOIN cat_vec v ON c.category = v.category
ORDER BY c.n_business DESC""")

# ---------------------------------------------------------------- ektelesi
timings = {}
results = {}
for name, df in [('a_nearest', q6a), ('a_limit_pizza', q6a_limit),
                 ('b_nearest', q6b), ('no_vector', no_vec), ('no_vector_list', no_vec_list)]:
    t0 = time.time()
    results[name] = df.collect()
    timings[name] = time.time() - t0

print('RESULT rep=%d %s' % (REP, ' '.join(f'{k}={v:.2f}' for k, v in timings.items())))

if REP == 1:
    for name in results:
        print(f'===== {name} =====')
        for row in results[name]:
            print(row)
    print('===== explain (a) NEAREST BY =====')
    q6a.explain(mode='formatted')
    print('===== explain (a) ORDER BY LIMIT, pizza =====')
    q6a_limit.explain(mode='formatted')
    print('===== explain (b) NEAREST BY =====')
    q6b.explain(mode='formatted')

spark.stop()
