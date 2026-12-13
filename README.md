# Big Data Analytics Final Project — 2015 U.S. Flight Delays & Cancellations

## 1. Environment & Setup

### Stack & Versions
- **Container OS & Runtime:** Ubuntu 22.04, Java 11, Python 3.10
- **Distributed Engines:** Apache Hadoop 3.3.6 (pseudo-distributed HDFS at `hdfs://localhost:9000`, YARN, JobHistory Server), Apache Spark 3.5.3 (`local[*]`)
- **Python Libraries:** `pandas==2.2.2`, `numpy==1.26.4`, `pyarrow==15.0.2`, `matplotlib==3.8.4`, `seaborn==0.13.2`, JupyterLab

### Starting the Environment
1. From the repository root on the host (Fedora Linux or Windows 11 WSL2), start the container:
   ```bash
   docker compose up -d
   ```
   *(Avoid `docker compose down -v` unless you want to wipe the named HDFS volume.)*
2. Open a shell inside the container:
   ```bash
   docker compose exec bigdata bash
   ```
3. **Web UIs & Services (mapped to `localhost`):**
   - JupyterLab: `http://localhost:8888` (token: `bda`)
   - HDFS NameNode UI: `http://localhost:9870` | DataNode UI: `http://localhost:9864`
   - YARN ResourceManager UI: `http://localhost:8088` | JobHistory UI: `http://localhost:19888`
   - Spark UI: `http://localhost:4040`

### Loading Raw Data into HDFS
Place the CSV files in `./data/` (gitignored), then load them into HDFS inside the container:
```bash
hdfs dfs -mkdir -p /data/raw/ /data/processed/
hdfs dfs -put /workspace/data/*.csv /data/raw/
```

---

## 2. Repository Structure

```text
├── docker-compose.yml              # Single-container Hadoop + Spark + Jupyter setup
├── docker/                         # Dockerfile, entrypoint.sh, requirements.txt, hadoop-conf/*.xml
├── data/                           # Local CSVs (gitignored; mounted at /workspace/data)
├── mapreduce/                      # Phase 3 Hadoop Streaming job
│   ├── mapper.py                   # Emits: airline<TAB>delay,1 (skips header & empty delays)
│   ├── combiner.py                 # Map-side partial sum & count: airline<TAB>sum,count
│   ├── reducer.py                  # Final average (2 decimals) & count per airline
│   └── run_job.sh                  # Runs streaming job, logs wall time, exports sorted output
├── notebooks/
│   ├── 01_cleaning_preprocessing.ipynb
│   └── 02_performance_comparison.ipynb
├── logs/                           # Hadoop Streaming execution logs
└── results/                        # MapReduce outputs, timings, benchmark CSVs & plots
```
---

## 3. Phase 1 — Problem Definition, Dataset & HDFS Storage

- **Dataset:** Kaggle *2015 Flight Delays and Cancellations* (U.S. Department of Transportation / Bureau of Transportation Statistics)
- **Dataset URL:** https://www.kaggle.com/datasets/usdot/flight-delays
- **Problem Statement:** Flight delays and cancellations disrupt airline operations, airport gate/runway capacity, and passenger schedules across the U.S. aviation network. This project builds an end-to-end distributed analytics pipeline in Hadoop and PySpark to quantify carrier reliability, isolate operational vs. external delay drivers, and model delay/cancellation risk.

### Analytical Questions
1. Which airlines have the worst on-time performance?
2. How do delay durations vary across different delay causes?
3. Which airports and routes are most prone to delays?
4. What causes delays, and how do those causes vary by airline and season?
5. What factors drive flight cancellations?

### Five Vs of Big Data
- **Volume:** `flights.csv` contains **5,819,079 flight records** across **31 columns** (**592.41 MB**), alongside `airlines.csv` and `airports.csv`.
- **Variety:** Multi-table relational CSVs combining numeric flight metrics (delays, taxi times, air time, distance), categorical codes (`AIRLINE`, `CANCELLATION_REASON` `A`–`D`), airport identifiers, and local `hhmm` time strings (including `2400`).
- **Veracity:** Contains structural, nested nulls for cancelled/diverted flights (e.g., 86,153 missing `DEPARTURE_DELAY`; 105,071 missing `ARRIVAL_DELAY`), delay-cause fields populated only when `ARRIVAL_DELAY >= 15`, and an October 2015 schema anomaly where 3-letter IATA airport codes are replaced by 5-digit numeric IDs.
- **Velocity:** Distributed as an annual historical batch archive, reflecting high-frequency operational telemetry generated continuously by thousands of daily commercial flights.
- **Value:** Enables data-driven benchmarking of carrier on-time performance, identification of bottleneck airports/routes, and predictive risk scoring for delays and cancellations.

### HDFS Storage Structure
All raw files reside under `/data/raw/` in HDFS (`hdfs://localhost:9000`):

| HDFS Path | Rows (excl. header) | Size (MB) | Role |
| :--- | ---: | ---: | :--- |
| `/data/raw/flights.csv` | 5,819,079 | 592.41 | Full dataset (31 columns) |
| `/data/raw/flights_50pct.csv` | 2,909,540 *(~2.91M)* | 296.20 | Random nested sample (50%) |
| `/data/raw/flights_25pct.csv` | 1,454,770 *(~1.45M)* | 148.11 | Random nested sample (25%) |
| `/data/raw/flights_10pct.csv` | 581,908 *(~0.58M)* | 59.24 | Random nested sample (10%) |
| `/data/raw/airlines.csv` | — | — | Lookup table for airline names |
| `/data/raw/airports.csv` | — | — | Lookup table for airport metadata |


## 4. Phase 2 — Distributed Data Processing & Exploratory Data Analysis *(In Progress)*

> **[PLACEHOLDER — To be completed after finalizing `notebooks/01_cleaning_preprocessing.ipynb`]**
> - **Cleaning & Preprocessing:** Type casting, `hhmm` time parsing, preserving structural nulls for cancelled/diverted flights (no artificial imputation), duplicate/validity checks, October 2015 numeric airport ID resolution, and feature engineering.
> - **Processed Storage:** Cleaned Parquet dataset saved to `hdfs://localhost:9000/data/processed/`.
> - **Exploratory Data Analysis:** PySpark DataFrame and Spark SQL aggregations, joins with `airlines.csv` and `airports.csv`, and visualizations addressing Analytical Questions 1–5.

---

## 5. Phase 3 — Distributed Processing & Performance Evaluation

### Benchmark Task
Across all completed flights (non-empty `ARRIVAL_DELAY`), compute the **mean `ARRIVAL_DELAY`** (rounded to 2 decimal places) and **completed flight count** for each of the **14 airlines**.

### Implementations
1. **Hadoop MapReduce (Hadoop Streaming in Python):**
   - `mapreduce/mapper.py`: Parses CSV rows via `csv.reader`, skips the header and records with empty `ARRIVAL_DELAY`, and emits `AIRLINE<TAB>delay,1` along with custom Hadoop counters (`skipped_empty_delay`, `skipped_malformed`).
   - `mapreduce/combiner.py`: Performs map-side partial aggregation (`AIRLINE<TAB>sum,count`), keeping the exact mapper output schema so the job remains valid whether or not Hadoop invokes the combiner.
   - `mapreduce/reducer.py`: Sums partial totals and counts per airline and outputs `AIRLINE<TAB>avg_delay<TAB>n_flights`.
2. **PySpark DataFrame & Spark SQL (`notebooks/02_performance_comparison.ipynb`):** Uses `spark.read.csv(..., header=True)`, casts `ARRIVAL_DELAY` to `int`, filters nulls, and aggregates with `groupBy("AIRLINE")`.
3. **PySpark RDD:** Uses `sc.textFile(...).mapPartitions(...)` with the same `csv.reader` parsing rules as `mapper.py`, followed by `reduceByKey` (which performs built-in map-side combining).
4. **Pandas:** Reads local CSVs with `usecols=["AIRLINE", "ARRIVAL_DELAY"]`, drops missing delays, and aggregates via `groupby("AIRLINE")`.

### Running Hadoop MapReduce
From `/workspace/mapreduce` inside the container:
```bash
./run_job.sh <hdfs_input> <hdfs_output> [combiner|nocombiner]

# Example (full dataset, with combiner):
./run_job.sh /data/raw/flights.csv /output/mr_avg_delay combiner
```
- Logs (including `WALL_TIME_MS`) are written to `/workspace/logs/mr_<output_name>_<mode>.log`.
- Sorted outputs are exported to `/workspace/results/<output_name>_<mode>.txt`.

### Combiner & Counter Verification (100% Dataset)
- **Record accounting:** `5,819,080` input lines = `5,714,008` mapped records + `105,071` skipped (`skipped_empty_delay`) + `1` header line.
- **Combiner impact:** Reduced map-output records sent to the reducer from `5,714,008` to `68` and shuffle bytes from `58,462,789` to `1,270` with identical final output. Single-run wall time remained nearly unchanged (`~57.8 s` with combiner vs. `~57.3 s` without combiner) because on a single node the shuffle writes to local disk rather than over a network, while YARN container start-up (~10+ s) and Python CSV parsing dominate runtime.

### Multi-Engine Performance Comparison
- **Methodology:** 3 repetitions per configuration in randomized order after an untimed warm-up pass (`spark.sql.shuffle.partitions=8`, `spark.driver.memory=3g`). Spark session start-up (`24.5 s` in initial benchmark) is measured separately.
- **Correctness:** All **36 of 36** Pandas/PySpark runs (plus Spark SQL) matched the MapReduce reference output within `0.011` minutes (`correct=True`).

| Engine | 10% (0.58M rows) | 25% (1.45M rows) | 50% (2.91M rows) | 100% (5.82M rows) | 10× Time Growth (100% / 10%) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Hadoop MapReduce** | 32.39 ± 4.14 s | 33.69 ± 1.38 s | 38.00 ± 2.34 s | ~57.8s single run) |
| **Pandas** | 0.76 ± 0.03 s | 1.98 ± 0.22 s | 4.15 ± 0.02 s | 8.17 ± 0.48 s | 10.75× |
| **PySpark DataFrame** | 1.22 ± 0.12 s | 2.18 ± 0.07 s | 4.28 ± 0.31 s | 7.39 ± 0.24 s | 6.06× |
| **PySpark RDD** | 2.57 ± 0.19 s | 8.86 ± 0.10 s | 9.95 ± 0.40 s | 14.40 ± 0.67 s | 5.60× |

*(Charts saved in `results/scalability.png` and `results/engine_comparison_100pct.png`.)*

### Key Findings & Interpretation
- **Ranking crossover with data size:** Pandas is fastest at 10% (`0.76 s` vs. `1.22 s` for PySpark DataFrame), but **PySpark DataFrame overtakes Pandas at 100%** (`7.39 s` vs. `8.17 s`).
- **Sub-linear scaling in Spark vs. linear scaling in Pandas:** Across a 10× input increase, Pandas scales linearly (`10.75×`), whereas PySpark DataFrame (`6.06×`) and RDD (`5.60×`) scale sub-linearly as fixed per-job scheduling overhead is amortized across more HDFS partitions/cores. On multi-tens-of-GB datasets, Pandas would hit single-node RAM limits (`MemoryError`), whereas Spark spills/distributes across partitions.
- **PySpark DataFrame vs. RDD:** DataFrame is roughly **2× faster** than RDD (`7.39 s` vs. `14.40 s` at 100%) because Catalyst/Tungsten executes CSV parsing, projection pruning, and aggregation natively inside the JVM without serializing rows across the JVM–Python worker boundary, whereas the RDD implementation parses every line in Python via `csv.reader`.
- **MapReduce fixed overhead:** MapReduce exhibits a high baseline (~32–38 s up to 50%) driven by YARN container allocation and JVM/Python subprocess launch overhead, making it unsuitable for interactive analytics but viable for fault-tolerant, disk-backed batch ETL on commodity clusters when memory is constrained.

### Methodological Caveats & Limitations
- **Single-machine Docker environment:** Spark (`local[*]`) and single-node YARN run on one host without network shuffle or multi-node data distribution.
- **Storage source asymmetry:** Pandas reads local CSVs from `/workspace/data`, while MapReduce and Spark read from HDFS.
- **Column pruning asymmetry:** Pandas (`usecols`) and Spark DataFrame project only 2 of 31 columns; Hadoop Streaming and PySpark RDD read and split all 31 columns per line.
- **Start-up accounting:** MapReduce wall time includes YARN job start-up; Spark session initialization is timed separately.
- **Nested random sampling:** Subsets (`10% ⊂ 25% ⊂ 50%`) are random nested samples (preserving seasonal/airline distributions rather than taking date-sorted prefixes), benchmarked over 3 repetitions.


### Quick Checklist to Lock In the Last Phase 3 Number
1. Run 3 full-data MapReduce runs and append their `WALL_TIME_MS` lines to `/workspace/results/mr_timings.txt`[cite: 3, 8]:
   ```bash
   cd /workspace/mapreduce
   for i in 1 2 3; do
     ./run_job.sh /data/raw/flights.csv /output/mr_avg_delay combiner
     grep "WALL_TIME_MS" /workspace/logs/mr_avg_delay_combiner.log >> /workspace/results/mr_timings.txt
   done

