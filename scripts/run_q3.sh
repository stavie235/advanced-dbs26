#!/bin/bash
# Query 3: DataFrame kai SQL, 3 epanalipseis i kathe mia (enallax), kathe fora se nea efarmogi.
# Ta INFO logs pane sto logs/, ta apotelesmata sta results/results_q3_df.txt kai results/results_q3_sql.txt
# (ta arxeia ksanagrafontai apo tin arxi, wste na periexoun mono tis 3 epanalipseis aftou tou run).
cd /home/stavie/advdb
mkdir -p logs results
rm -f results/results_q3_df.txt results/results_q3_sql.txt
SUBMIT="/opt/spark/bin/spark-submit \
  --master spark://stavie-B650M-D3HP:7077 \
  --driver-memory 2g \
  --executor-cores 1 --executor-memory 2g --total-executor-cores 4"
for rep in 1 2 3; do
  $SUBMIT src/q3_df.py  "$rep" 2> "logs/q3_df_${rep}.log"  | tee -a results/results_q3_df.txt
  $SUBMIT src/q3_sql.py "$rep" 2> "logs/q3_sql_${rep}.log" | tee -a results/results_q3_sql.txt
done
grep RESULT results/results_q3_df.txt results/results_q3_sql.txt
