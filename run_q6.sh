#!/bin/bash
# Query 6: 3 epanalipseis, kathe fora se nea efarmogi, 4 executors x (1 core, 2 GB).
# Ta INFO logs pane sto logs/, ta apotelesmata sto results_q6.txt

cd /home/stavie/advdb
mkdir -p logs

SUBMIT="/opt/spark/bin/spark-submit \
  --master spark://stavie-B650M-D3HP:7077 \
  --driver-memory 2g \
  --executor-cores 1 --executor-memory 2g --total-executor-cores 4"

for rep in 1 2 3; do
  echo ">>> q6, epanalipsi $rep"
  $SUBMIT q6.py "$rep" 2> "logs/q6_${rep}.log"
done | tee results_q6.txt

echo
echo "===== Xronoi ====="
grep RESULT results_q6.txt
