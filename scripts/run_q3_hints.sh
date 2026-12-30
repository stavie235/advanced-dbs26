#!/bin/bash
# Query 3: strategikes join sto review x user, me AQE on kai off, 3 epanalipseis i kathe mia.
# Kathe ektelesi se nea efarmogi. Ta INFO logs pane sto logs/, ta apotelesmata sto results/results_q3_hints.txt
# An kapoia ektelesi apotyxei (p.x. OutOfMemoryError), grafetai FAILED kai synexizei.

cd /home/stavie/advdb
mkdir -p logs results

SUBMIT="/opt/spark/bin/spark-submit \
  --master spark://stavie-B650M-D3HP:7077 \
  --driver-memory 2g \
  --executor-cores 1 --executor-memory 2g --total-executor-cores 4"

{
  for aqe in on off; do
    for hint in none broadcast merge shuffle_hash; do
      for rep in 1 2 3; do
        echo ">>> hint=$hint aqe=$aqe, epanalipsi $rep"
        $SUBMIT src/q3_hints.py "$hint" "$aqe" "$rep" 2> "logs/q3_${hint}_${aqe}_${rep}.log"
        code=$?
        [ $code -ne 0 ] && echo "FAILED hint=$hint aqe=$aqe rep=$rep exit=$code"
      done
    done
  done

  # SHUFFLE_REPLICATE_NL: mono explain + (proairetika) deigma 0,1%
  echo ">>> shuffle_replicate_nl, mono explain"
  $SUBMIT src/q3_hints.py shuffle_replicate_nl on 1 explain 2> logs/q3_snl_explain.log
  echo ">>> shuffle_replicate_nl, deigma 0.1%"
  $SUBMIT src/q3_hints.py shuffle_replicate_nl on 1 sample 2> logs/q3_snl_sample.log \
    || echo "FAILED hint=shuffle_replicate_nl sample"
} | tee results/results_q3_hints.txt

echo
echo "===== Xronoi ====="
grep -E 'RESULT|FAILED' results/results_q3_hints.txt
