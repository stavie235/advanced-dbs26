# advanced-dbs26

Εξαμηνιαία εργασία για το μάθημα «Προχωρημένα Θέματα Βάσεων Δεδομένων» (ΣΗΜΜΥ ΕΜΠ, 2026-27).
Ανάλυση των δεδομένων Yelp, GloVe και ACS με Apache Spark 4.2.1 (DataFrame και SQL API) σε standalone cluster.

**Ομάδα:** Κατερίνα Ντερτιλή (03122056), Σταυρούλα Τσούτσουρα (03122037)

## Δομή

| Φάκελος | Περιεχόμενο |
|---|---|
| `src/` | Ο κώδικας των ερωτημάτων (PySpark) |
| `scripts/` | Τα scripts εκτέλεσης, με το `spark-submit` και τις ρυθμίσεις κάθε πειράματος |
| `results/` | Η έξοδος των εκτελέσεων: αποτελέσματα, `explain()` και χρόνοι (γραμμές `RESULT`) |
| `eventlogs/` | Τα συμπιεσμένα event logs των εκτελέσεων που αναφέρουμε |

## Τι υπάρχει για κάθε ζητούμενο

| Ζητούμενο | Κώδικας (`src/`) | Εκτέλεση (`scripts/`) | Αποτελέσματα (`results/`) | Event logs (`eventlogs/`) |
|---|---|---|---|---|
| 0: μετατροπή σε Parquet | `convert_to_parquet.py` | βλ. παρακάτω | - | `q0_2026-11-04.tar.gz` |
| 0: σύγκριση JSON / Parquet | `compare_formats.py` | `run_q0.sh` | `results_q0.txt` | `q0_2026-11-04.tar.gz` |
| Query 1 | `q1_df.py`, `q1_sql.py` | βλ. παρακάτω | `results_q1_df.txt`, `results_q1_sql.txt` | `q1_q2_2026-11-23.tar.gz` |
| Query 1: με και χωρίς cache | `q1_df_cache.py`, `q1_sql_cache.py` | `run_q1.sh`, `run_q1_sql.sh` | `results_q1_cache.txt`, `results_q1_cacheall.txt`, `results_q1_sql_cache.txt` | `q1_q2_2026-11-23.tar.gz` |
| Query 2 | `q2_df.py`, `q2_sql.py` | `run_q2.sh` | `results_q2_df.txt`, `results_q2_sql.txt` | `q1_q2_2026-11-23.tar.gz` |
| Query 3 | `q3_df.py`, `q3_sql.py` | `run_q3.sh` | `results_q3_df.txt`, `results_q3_sql.txt` | `q3_2026-11-23_2026-12-06.tar.gz` |
| Query 3: join hints, AQE | `q3_hints.py`, `q3_sql_hints.py` | `run_q3_hints.sh`, `run_q3_sql_hints.sh` | `results_q3_hints.txt`, `results_q3_sql_hints.txt` | `q3_2026-11-23_2026-12-06.tar.gz` |
| Query 4 | `q4.py` | `run_q4.sh` | `results_q4.txt` | `q4_2026-11-27.tar.gz` |
| Query 4: κλιμάκωση | `q4.py` | `run_q4_scaling.sh a` | `results_q4_scaling.txt` | `q4_2026-11-27.tar.gz` |
| Query 5 | `q5.py` | `run_q5.sh` | `results_q5.txt` | `q5_2026-12-06.tar.gz` |
| Query 6 | `q6.py` | `run_q6.sh` | `results_q6.txt` | `q6_2026-11-27.tar.gz` |

## Εκτέλεση

Χρειάζονται Spark 4.2.x στο `/opt/spark`, Java 21 και Python 3.12, με τον master, τον worker και τον
History Server σε λειτουργία. Τα δεδομένα δεν περιλαμβάνονται: τα αρχικά αρχεία μπαίνουν στο `raw/` και τα Parquet
γράφονται στο `parquet/`.

Οι διαδρομές (`/home/stavie/advdb`) και η διεύθυνση του master (`spark://stavie-B650M-D3HP:7077`) είναι γραμμένες
μέσα στα αρχεία και αλλάζουν για άλλον υπολογιστή.

```bash
./scripts/run_q5.sh
```

Κάθε script γράφει στο `results/` στα ίδια αρχεία με τα παραδοτέα αποτελέσματα.

### Εκτελέσεις χωρίς δικό τους script

```bash
cd /home/stavie/advdb
SUBMIT="/opt/spark/bin/spark-submit --master spark://stavie-B650M-D3HP:7077 --driver-memory 2g
  --executor-cores 1 --executor-memory 2g --total-executor-cores 4"

# Ζητούμενο 0: μετατροπή σε Parquet
$SUBMIT src/convert_to_parquet.py /home/stavie/advdb/raw /home/stavie/advdb/parquet

# Query 1: αποτελέσματα και explain
$SUBMIT src/q1_df.py  > results/results_q1_df.txt
$SUBMIT src/q1_sql.py > results/results_q1_sql.txt

# Query 1: cache() σε όλο το review, DataFrame (3 επαναλήψεις)
for rep in 1 2 3; do
  $SUBMIT src/q1_df_cache.py cacheall "$rep"
done | tee results/results_q1_cacheall.txt
```

(σε bash· το zsh δεν χωρίζει το `$SUBMIT` σε λέξεις)

### Event logs

```bash
tar xzf eventlogs/q5_2026-12-06.tar.gz -C <φάκελος του spark.history.fs.logDirectory>
```

Μετά οι εφαρμογές εμφανίζονται στον History Server (`http://localhost:18080`).
