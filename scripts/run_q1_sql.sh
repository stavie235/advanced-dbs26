#!/bin/bash
# Query 1 (SQL): xwris / me cache / cacheall, 3 epanalipseis i kathe mia, kathe fora se nea efarmogi.
# Ta INFO logs pane sto logs/, ta apotelesmata sto results/results_q1_sql_cache.txt

cd /home/stavie/advdb
mkdir -p logs results

SUBMIT="/opt/spark/bin/spark-submit \
  --master spark://stavie-B650M-D3HP:7077 \
  --driver-memory 2g \
  --executor-cores 1 --executor-memory 2g --total-executor-cores 4"

for mode in nocache cache cacheall; do
  for rep in 1 2 3; do
    echo ">>> sql $mode, epanalipsi $rep"
    $SUBMIT src/q1_sql_cache.py "$mode" "$rep" 2> "logs/q1_sql_${mode}_${rep}.log"
  done
done | tee results/results_q1_sql_cache.txt

echo
echo "===== Xronoi ====="
grep RESULT results/results_q1_sql_cache.txt
