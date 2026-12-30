#!/bin/bash
# Query 5: synolikoi poroi 4 cores / 8 GB se 3 diamorfwseis, 3 epanalipseis i kathe mia,
# kathe fora se nea efarmogi. Oi diamorfwseis enallassontai ana epanalipsi wste to page cache
# na min evnoei mono mia.
#   1 executor  x 4 cores, 8 GB
#   2 executors x 2 cores, 4 GB
#   4 executors x 1 core,  2 GB
# Ta INFO logs pane sto logs/, ta apotelesmata sto results/results_q5.txt
#
# TREXE TO SE EKSWTERIKO TERMINAL (oxi sto VS Code): i 1x8GB + driver 2GB thelei ~11 GB.

cd /home/stavie/advdb
mkdir -p logs results

# executors cores mem
CONFIGS=("1 4 8g" "2 2 4g" "4 1 2g")

for rep in 1 2 3; do
  for cfg in "${CONFIGS[@]}"; do
    read -r n cores mem <<< "$cfg"
    label="${n}x${cores}core"
    echo ">>> q5 $label ($mem), epanalipsi $rep"
    /opt/spark/bin/spark-submit \
      --master spark://stavie-B650M-D3HP:7077 \
      --driver-memory 2g \
      --executor-cores "$cores" --executor-memory "$mem" --total-executor-cores 4 \
      src/q5.py "$rep" "$label" 2> "logs/q5_${label}_${rep}.log" \
      || echo "FAILED $label rep=$rep"
  done
done | tee results/results_q5.txt

echo
echo "===== Xronoi ====="
grep -E 'RESULT|FAILED' results/results_q5.txt
