#!/bin/bash
# Query 4, meros 1: ekdoxes (a) xwris NEAREST BY kai (b) me NEAREST BY,
# 4 executors x (1 core, 2 GB), 3 epanalipseis i kathe mia, kathe fora se nea efarmogi.
# Ta INFO logs pane sto logs/, ta apotelesmata sto results/results_q4.txt

cd /home/stavie/advdb
mkdir -p logs results

SUBMIT="/opt/spark/bin/spark-submit \
  --master spark://stavie-B650M-D3HP:7077 \
  --driver-memory 2g \
  --executor-cores 1 --executor-memory 2g --total-executor-cores 4"

for rep in 1 2 3; do
  for v in a b; do
    echo ">>> q4 ekdoxi $v, epanalipsi $rep"
    $SUBMIT src/q4.py "$v" "$rep" 4x1core 2> "logs/q4_${v}_${rep}.log" \
      || echo "FAILED version=$v rep=$rep"
  done
done | tee results/results_q4.txt

echo
echo "===== Xronoi ====="
grep -E 'RESULT|FAILED' results/results_q4.txt
