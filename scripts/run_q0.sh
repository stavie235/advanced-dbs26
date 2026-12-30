#!/bin/bash
# Trexei kathe ekdoxi 3 fores, kathe fora se nea efarmogi.
# Ta INFO logs pane sto logs/, ta apotelesmata sto results/results_q0.txt

cd /home/stavie/advdb
mkdir -p logs results

SUBMIT="/opt/spark/bin/spark-submit \
  --master spark://stavie-B650M-D3HP:7077 \
  --driver-memory 2g \
  --executor-cores 1 --executor-memory 2g --total-executor-cores 4"

for mode in infer schema parquet; do
  for rep in 1 2 3; do
    echo ">>> $mode, epanalipsi $rep"
    $SUBMIT src/compare_formats.py "$mode" "$rep" 2> "logs/q0_${mode}_${rep}.log"
  done
done | tee results/results_q0.txt

echo
echo "===== Xronoi ====="
grep RESULT results/results_q0.txt
