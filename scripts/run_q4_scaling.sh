#!/bin/bash
# Query 4, meros 2: i taxyteri ekdoxi se 2 executors x 3 GB, me 1, 2 kai 4 cores o kathenas.
# I mnimi menei statheri wste na allazei mono to plithos twn pyrinwn.
# Xrisi: ./scripts/run_q4_scaling.sh <a|b>   (i taxyteri ekdoxi apo to run_q4.sh)
# Ta apotelesmata sto results/results_q4_scaling.txt

VERSION=${1:?dwse tin taxyteri ekdoxi: a i b}

cd /home/stavie/advdb
mkdir -p logs results

for cores in 1 2 4; do
  total=$((2 * cores))
  for rep in 1 2 3; do
    echo ">>> q4 ekdoxi $VERSION, 2 executors x $cores cores, epanalipsi $rep"
    /opt/spark/bin/spark-submit \
      --master spark://stavie-B650M-D3HP:7077 \
      --driver-memory 2g \
      --executor-cores "$cores" --executor-memory 3g --total-executor-cores "$total" \
      src/q4.py "$VERSION" "$rep" "2x${cores}core" 2> "logs/q4_scaling_${VERSION}_${cores}c_${rep}.log" \
      || echo "FAILED version=$VERSION cores=$cores rep=$rep"
  done
done | tee results/results_q4_scaling.txt

echo
echo "===== Xronoi ====="
grep -E 'RESULT|FAILED' results/results_q4_scaling.txt
