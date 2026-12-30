#!/bin/bash
# Query 2: DataFrame και SQL, 3 epanalipseis i kathe mia (enallax), kathe fora se nea efarmogi.
cd /home/stavie/advdb
mkdir -p logs results
SUBMIT="/opt/spark/bin/spark-submit \
  --master spark://stavie-B650M-D3HP:7077 \
  --driver-memory 2g \
  --executor-cores 1 --executor-memory 2g --total-executor-cores 4"
for rep in 1 2 3; do
  $SUBMIT src/q2_df.py  "$rep" 2> "logs/q2_df_${rep}.log"  | tee -a results/results_q2_df.txt
  $SUBMIT src/q2_sql.py "$rep" 2> "logs/q2_sql_${rep}.log" | tee -a results/results_q2_sql.txt
done
grep RESULT results/results_q2_df.txt results/results_q2_sql.txt
