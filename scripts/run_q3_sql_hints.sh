#!/bin/bash
# Query 3: hints sto SQL (/*+ BROADCAST(u) */ k.lp.) sto review x user, MONO explain (xwris ektelesi).
# Mia efarmogi, 4 executors x (1 core, 2 GB). Ta INFO logs sto logs/, to explain sto results/results_q3_sql_hints.txt
cd /home/stavie/advdb
mkdir -p logs results
/opt/spark/bin/spark-submit \
  --master spark://stavie-B650M-D3HP:7077 \
  --driver-memory 2g \
  --executor-cores 1 --executor-memory 2g --total-executor-cores 4 \
  src/q3_sql_hints.py 2> logs/q3_sql_hints.log > results/results_q3_sql_hints.txt \
  || echo "FAILED q3_sql_hints"
grep JOINS results/results_q3_sql_hints.txt
