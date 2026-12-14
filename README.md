# Big Data Analytics Final Project: 2015 U.S. Flight Delays & Cancellations

An end-to-end distributed data engineering and analytics pipeline built on **Apache Hadoop (HDFS / YARN / MapReduce)** and **Apache Spark (PySpark DataFrames, Spark SQL, RDDs, MLlib, and XGBoost on Spark)** to analyze the 2015 U.S. Department of Transportation flight on-time performance dataset.

## Table of Contents

1. [Problem Definition & Analytical Questions](#1-problem-definition--analytical-questions)

2. [Dataset & HDFS Storage Architecture](#2-dataset--hdfs-storage-architecture)

3. [Environment & Tech Stack](#3-environment--tech-stack)

4. [Repository Structure](#4-repository-structure)

5. [Setup & Execution Instructions](#5-setup--execution-instructions)

6. [Pipeline Overview (Phases 1–4)](#6-pipeline-overview-phases-14)

7. [Known Data Quirks & Methodological Caveats](#7-known-data-quirks--methodological-caveats)

## 1. Problem Definition & Analytical Questions

Flight delays and cancellations impose major operational costs on airlines and disrupt passenger schedules across the U.S. aviation network. This project processes ~5.82 million domestic flight records from 2015 to quantify delay patterns, isolate root causes, evaluate distributed processing frameworks at scale, and build predictive analytics for pre-departure arrival delay classification.

### Analytical Questions

1. Which airlines have the worst on-time performance?

2. How do delay durations vary across different delay causes?

3. Which airports and routes are most prone to delays?

4. What causes delays, and how do those causes vary by airline and season?

5. What factors drive flight cancellations?

### Five Vs of Big Data

* **Volume:** `flights.csv` contains **5,819,079 flight records** across **31 columns** (**592.41 MB**), alongside `airlines.csv` and `airports.csv`.

* **Variety:** Multi-table relational CSVs combining numeric flight metrics (delays, taxi times, air time, distance), categorical codes (`AIRLINE`, `CANCELLATION_REASON` `A`–`D`), airport identifiers, and local `hhmm` time strings (including `2400`).

* **Veracity:** Contains structural, nested nulls for cancelled/diverted flights (e.g., 86,153 missing `DEPARTURE_DELAY`; 105,071 missing `ARRIVAL_DELAY`), delay-cause fields populated only when `ARRIVAL_DELAY >= 15`, and an October 2015 schema anomaly where 3-letter IATA airport codes are replaced by 5-digit numeric IDs.

* **Velocity:** Distributed as an annual historical batch archive, reflecting high-frequency operational telemetry generated continuously by thousands of daily commercial flights.

* **Value:** Enables data-driven benchmarking of carrier on-time performance, identification of bottleneck airports/routes, and pre-departure predictive risk scoring for arrival delays.

## 2. Dataset & HDFS Storage Architecture

* **Dataset Name:** 2015 Flight Delays and Cancellations (U.S. Department of Transportation / Bureau of Transportation Statistics)

* **Dataset URL:** https://www.kaggle.com/datasets/usdot/flight-delays

* **Primary Table (`flights.csv`):** 5,819,079 flight records, 31 columns (~592 MB)

* **Lookup Tables:**

  * `airlines.csv` — 14 airline IATA codes and carrier names

  * `airports.csv` — 322 airport IATA codes, names, cities, states, and coordinates

### HDFS Directory Layout (`hdfs://localhost:9000`)

```text
/data/
├── raw/
│   ├── flights.csv           # Full dataset (5,819,079 rows, ~592 MB)
│   ├── flights_10pct.csv     # 10% random sample (~0.58M rows)
│   ├── flights_25pct.csv     # 25% random sample (~1.45M rows)
│   ├── flights_50pct.csv     # 50% random sample (~2.91M rows)
│   ├── airlines.csv          # Airline lookup (14 rows)
│   └── airports.csv          # Airport lookup (322 rows)
└── clean/
    └── flights_clean/        # Cleaned & enriched Parquet dataset partitioned by MONTH
```

## 3. Environment & Tech Stack

All components run inside a single containerized Ubuntu 22.04 environment managed via Docker Compose (tested on Fedora Linux and Windows 11 with WSL2):

| Component | Version / Configuration |
| :--- | :--- |
| **Hadoop** | Apache Hadoop 3.3.6 (Pseudo-distributed HDFS, YARN, JobHistory Server) |
| **Apache Spark** | PySpark 3.5.3 (`local[*]` mode, `spark.driver.memory=2g`, `spark.sql.shuffle.partitions=16`) |
| **ML Framework** | PySpark MLlib (`Pipeline`, `StringIndexer`, `OneHotEncoder`, `StandardScaler`, `VectorAssembler`) + `xgboost==2.1.4` (`SparkXGBClassifier`) |
| **Interactive Environment** | JupyterLab (token: `bda`) |
| **Python Libraries** | `pandas==2.2.2`, `numpy==1.26.4`, `pyarrow==15.0.2`, `matplotlib==3.8.4`, `seaborn==0.13.2`, `xgboost==2.1.4` |

### Exposed Web UIs & Ports

| Service | Host URL |
| :--- | :--- |
| **JupyterLab** | `http://localhost:8888` (Token: `bda`) |
| **HDFS NameNode UI** | `http://localhost:9870` |
| **HDFS DataNode UI** | `http://localhost:9864` |
| **YARN ResourceManager UI** | `http://localhost:8088` |
| **MapReduce JobHistory UI** | `http://localhost:19888` |
| **Spark Application UI** | `http://localhost:4040` |

## 4. Repository Structure

```text
.
├── docker-compose.yml              # Single-container Hadoop + Spark + JupyterLab service & volume mounts
├── .gitattributes                  # Enforces LF line endings across Linux and Windows/WSL2
├── docker/
│   ├── Dockerfile                  # Ubuntu 22.04 + Java 11 + Hadoop 3.3.6 + Spark 3.5.3 + Python deps
│   ├── entrypoint.sh               # Initializes/starts HDFS, YARN, JobHistory Server, and JupyterLab
│   ├── requirements.txt            # Pinned Python dependencies
│   └── hadoop-conf/                # core-site.xml, hdfs-site.xml, yarn-site.xml, mapred-site.xml
├── data/                           # Local raw & sampled CSV files (gitignored, mounted to /workspace/data)
├── machine_learning/               # Phase 4 datasets and saved SparkXGBClassifier model artifacts
├── mapreduce/
│   ├── mapper.py                   # Hadoop Streaming mapper: emits <AIRLINE>\t<ARRIVAL_DELAY>,1
│   ├── combiner.py                 # Local pre-aggregation summing delay and count per airline
│   ├── reducer.py                  # Computes final average arrival delay (2 decimals) & flight count
│   └── run_job.sh                  # CLI runner supporting combiner/nocombiner modes & wall-clock timing
├── notebooks/
│   ├── 01_cleaning_preprocessing.ipynb   # Phase 2: Profiling, cleaning, feature engineering, joins, EDA
│   ├── 02_performance_comparison.ipynb   # Phase 3: Multi-engine & multi-scale benchmark evaluation
│   └── 03_ml_modeling.ipynb              # Phase 4: Distributed XGBoost arrival delay classification
├── logs/                           # Hadoop Streaming & execution logs
└── results/                        # Saved benchmark timings (e.g., mr_timings.txt) and figures
```

## 5. Setup & Execution Instructions

### 5.1 Start the Cluster & JupyterLab

From the repository root:

```bash
docker compose up -d
```

> **Warning:** HDFS data is persisted in a Docker named volume. Do **not** run `docker compose down -v` unless you intend to wipe HDFS storage.

### 5.2 Verify HDFS Data

Check that the raw datasets are loaded in HDFS:

```bash
docker exec -it bigdata hdfs dfs -ls -h /data/raw
```

*(If `/data/raw` is empty on a fresh volume, upload the files from `/workspace/data/` using `hdfs dfs -put /workspace/data/*.csv /data/raw/`.)*

### 5.3 Run Phase 2: Cleaning, Preprocessing & EDA

1. Open JupyterLab at `http://localhost:8888` (token: `bda`).

2. Open `notebooks/01_cleaning_preprocessing.ipynb` (set `SAMPLE_FRACTION = 1.0` for the full dataset run, or `0.1` for fast prototyping).

3. Run all cells from top to bottom. The cleaned Parquet dataset is saved to `hdfs://localhost:9000/data/clean/flights_clean` (partitioned by `MONTH`), and figures are exported to `notebooks/figures/`.

4. Ensure the final `spark.stop()` cell executes cleanly to release resources.

### 5.4 Run Phase 3: Hadoop Streaming MapReduce & Benchmarks

Run the Hadoop Streaming job directly inside the container and append the `WALL_TIME_MS` lines to `/workspace/results/mr_timings.txt`:

```bash
# With Combiner
bash /workspace/mapreduce/run_job.sh /data/raw/flights.csv /data/output/mr_combiner combiner \
  | grep '^WALL_TIME_MS=' >> /workspace/results/mr_timings.txt

# Without Combiner
bash /workspace/mapreduce/run_job.sh /data/raw/flights.csv /data/output/mr_nocombiner nocombiner
```

Then run `notebooks/02_performance_comparison.ipynb` (with no other active Spark sessions) to benchmark **Hadoop MapReduce**, **Pandas**, **PySpark RDD**, and **PySpark DataFrame** across 10%, 25%, 50%, and 100% dataset scales.

### 5.5 Run Phase 4: Pre-Departure Arrival Delay Classification

1. Ensure `/workspace/machine_learning/data/` contains `flights.csv` and `airports.csv` (and `xgboost==2.1.4` is installed in the container).

2. Open `notebooks/03_ml_modeling.ipynb` in JupyterLab (with no other active Spark sessions).

3. Run all cells to prepare features, fit the PySpark `Pipeline` on Jan–Sep flights, train `SparkXGBClassifier`, save the trained model to `/workspace/machine_learning`, and evaluate on Oct–Dec flights.

## 6. Pipeline Overview (Phases 1–4)

### Phase 1: Problem Definition & Storage

* Ingested the 592 MB `flights.csv` dataset along with `airlines.csv` and `airports.csv` into HDFS under `/data/raw`, plus nested random samples (`10%`, `25%`, `50%`) for scalability testing.

* Documented the Five Vs of Big Data and HDFS block/directory structure *(see final report)*.

### Phase 2: Distributed Cleaning, Feature Engineering & EDA (`01_cleaning_preprocessing.ipynb`)

* **Schema & Type Standardization:** Enforced explicit `StructType` schema on CSV ingestion; trimmed and upper-cased string identifiers (`AIRLINE`, `TAIL_NUMBER`, `ORIGIN_AIRPORT`, `DESTINATION_AIRPORT`, `CANCELLATION_REASON`); cast `CANCELLED` and `DIVERTED` to integers; constructed `FL_DATE`.

* **Deduplication & Validity Filtering:** Verified composite flight keys (`YEAR`, `MONTH`, `DAY`, `AIRLINE`, `FLIGHT_NUMBER`, `ORIGIN_AIRPORT`, `DESTINATION_AIRPORT`, `SCHEDULED_DEPARTURE`) and removed records with invalid dates, out-of-range days, non-positive distance/scheduled time, invalid `hhmm` times, or identical origin/destination airports.

* **Inconsistency Resolution:** Filtered out October 2015 records containing 5-digit numeric DOT airport IDs (`length != 3`) so lookup joins with `airports.csv` resolve with 0 unmatched records; classified flights into `COMPLETED`, `DIVERTED`, and `CANCELLED`.

* **Domain-Aware Missing Value Handling:**

  * Filled the 5 delay-cause columns (`AIR_SYSTEM_DELAY`, `SECURITY_DELAY`, `AIRLINE_DELAY`, `LATE_AIRCRAFT_DELAY`, `WEATHER_DELAY`) with `0.0` (only populated by BTS when `ARRIVAL_DELAY >= 15`).

  * Filled missing `TAIL_NUMBER` with `"UNKNOWN"` and decoded `CANCELLATION_REASON` (`A`–`D`) into `CANCELLATION_REASON_DESC`.

  * Preserved `NULL` values for departure/arrival/taxi/air times on cancelled and diverted flights rather than imputing non-existent flight events.

* **Outlier Detection (IQR):** Computed `1.5 * IQR` bounds on completed flights for delay and operational columns, adding `*_OUTLIER` flags and `*_CAPPED` columns for `DEPARTURE_DELAY`, `ARRIVAL_DELAY`, `TAXI_OUT`, and `TAXI_IN`.

* **Feature Engineering & Broadcast Joins:** Derived `SCHED_DEP_HOUR`, `SCHED_ARR_HOUR`, `DEP_TIME_BLOCK`, `DAY_NAME`, `MONTH_NAME`, `SEASON`, `IS_WEEKEND`, `DISTANCE_BUCKET`, `ROUTE`, `DEP_DEL15`, `ARR_DEL15`, `AVG_SPEED_MPH`, `TAXI_TOTAL`, and `DELAY_GAIN`, then broadcast-joined `airlines.csv` and `airports.csv`.

### Phase 3: Distributed Processing & Performance Evaluation (`mapreduce/` & `02_performance_comparison.ipynb`)

* **Benchmark Workload:** Compute average `ARRIVAL_DELAY` (rounded to 2 decimal places) and completed flight count per airline across all 14 carriers.

* **Combiner Impact & Output Verification (Full 5.82M-Row Dataset):**

  * Input records: `5,819,080` (`5,714,008` completed flights mapped + `105,071` skipped with null delay + `1` header).

  * `combiner.py` reduced map-to-reduce records from **5,714,008 → 68** and shuffle bytes from **47,034,743 → 1,270** with identical final output (`14` airline rows).

  * All **36 of 36** Pandas, PySpark RDD, and PySpark DataFrame runs matched the Hadoop MapReduce output.

* **Cross-Engine Scalability Comparison (Mean ± Std execution time, in seconds):**

| Engine | 10% (0.58M rows) | 25% (1.45M rows) | 50% (2.91M rows) | 100% (5.82M rows) |
| :--- | :---: | :---: | :---: | :---: |
| **Hadoop MapReduce (Streaming)** | `32.72 ± 2.65` | `35.11 ± 2.62` | `41.30 ± 4.17` | `42.24 ± 1.46` |
| **PySpark DataFrame** | `0.91 ± 0.06` | `1.44 ± 0.02` | `2.63 ± 0.09` | `5.29 ± 0.11` |
| **Pandas** | `0.54 ± 0.04` | `1.31 ± 0.16` | `2.91 ± 0.17` | `6.32 ± 0.30` |
| **PySpark RDD** | `1.69 ± 0.10` | `6.70 ± 0.21` | `7.06 ± 0.22` | `10.70 ± 0.44` |

* **Key Scalability Insights:**
  * **Pandas vs. PySpark DataFrame Crossover:** Pandas leads on small data (`0.54 s` vs. `0.91 s` at 10%), pulls roughly even at 25% (`1.31 s` vs. `1.44 s`), and is overtaken by PySpark DataFrame's Catalyst optimizer and multi-core execution at 50% (`2.63 s` vs. `2.91 s`) and 100% (`5.29 s` vs. `6.32 s`).
  * **Speedup over MapReduce (100% Scale):** PySpark DataFrame is **~7.98× faster** (`5.29 s` vs. `42.24 s`), Pandas is **~6.68× faster** (`6.32 s`), and PySpark RDD is **~3.95× faster** (`10.70 s`).

### Phase 4: Distributed Machine Learning — Pre-Departure Arrival Delay Classification (`03_ml_modeling.ipynb`)

* **Problem Formulation & Target:** Binary classification predicting whether an operated flight will arrive more than 15 minutes late (`label = 1` if `ARRIVAL_DELAY > 15`, else `0`) using strictly pre-departure features.

* **Leakage Prevention & Filtering:**

  * Excluded cancelled (`CANCELLED == 1`), diverted (`DIVERTED == 1`), and null-`ARRIVAL_DELAY` rows (`5,714,008` completed flights retained).

  * Dropped all post-departure/in-flight columns (`DEPARTURE_DELAY`, `DEPARTURE_TIME`, `ARRIVAL_TIME`, `ARRIVAL_DELAY`, `TAXI_OUT`, `TAXI_IN`, `WHEELS_OFF`, `WHEELS_ON`, `ELAPSED_TIME`, `AIR_TIME`, `CANCELLED`, `CANCELLATION_REASON`, `DIVERTED`, and the 5 delay-cause columns) as well as non-generalizable identifiers (`YEAR`, `TAIL_NUMBER`, `FLIGHT_NUMBER`).

* **Spatial Representation & Temporal Split:**

  * Left-joined `airports.csv` twice to map `ORIGIN_AIRPORT` and `DESTINATION_AIRPORT` to `ORIGIN_LATITUDE`, `ORIGIN_LONGITUDE`, `DESTINATION_LATITUDE`, and `DESTINATION_LONGITUDE`, dropped records with missing coordinates (including October 2015 numeric DOT airport IDs), and dropped raw IATA code strings.

  * Used a chronological train/test split to prevent temporal leakage:

    * **Training set (Months 1–9):** `4,291,428` flights (`804,183` delayed / `3,487,245` on-time; `18.74%` positive rate).

    * **Testing set (Months 10–12):** `930,572` flights (`160,690` delayed / `769,882` on-time; `17.27%` positive rate).

* **PySpark MLlib Feature Pipeline (fit strictly on training data, 23-element feature vector):**

  * Categorical encoding: `StringIndexer` + `OneHotEncoder` on `AIRLINE` (14 carriers).

  * Standardization (`StandardScaler` with `withMean=True, withStd=True`): `DISTANCE`, `SCHEDULED_DEPARTURE`, `SCHEDULED_ARRIVAL`, `ORIGIN_LATITUDE`, `ORIGIN_LONGITUDE`, `DESTINATION_LATITUDE`, `DESTINATION_LONGITUDE`.

  * Calendar features: Min-max scaled `MONTH` (`(MONTH - 1) / 11.0`) and unscaled `DAY_OF_WEEK`.

* **Model & Hyperparameters (`SparkXGBClassifier`, XGBoost 2.1.4):**

  * `n_estimators=200`, `max_depth=6`, `learning_rate=0.05`, `subsample=0.8`, `colsample_bytree=0.8`, `min_child_weight=5`, `reg_alpha=0.1`, `reg_lambda=5.0`, `eval_metric="logloss"`, `seed=42`.

  * Trained in **2.95 minutes** on 4.29M training rows and saved to `/workspace/machine_learning`.

* **Test Set Evaluation (Oct–Dec, `930,572` flights):**

| Confusion Matrix / Metric | Value |
| :--- | :---: |
| **True Positives (TP)** | `140,000` |
| **False Positives (FP)** | `15,593` |
| **False Negatives (FN)** | `19,182` |
| **True Negatives (TN)** | `755,797` |
| **Accuracy** | `0.9626` (`96.26%`) |
| **Precision** | `0.8998` (`89.98%`) |
| **Recall** | `0.8795` (`87.95%`) |
| **F1-Score** | `0.8895` (`88.95%`) |

## 7. Known Data Quirks & Methodological Caveats

1. **October 2015 Numeric Airport IDs:** In October 2015, `ORIGIN_AIRPORT` and `DESTINATION_AIRPORT` use 5-digit DOT numeric IDs instead of 3-letter IATA codes (~8.4% of rows). Phase 2 filters to 3-character IATA codes prior to joining with `airports.csv`, and Phase 4 drops rows whose airport codes fail to match coordinates in `airports.csv`.

2. **Local `hhmm` Time & Time-Zone Offsets:** Scheduled and actual timestamps are stored as local `hhmm` integers/strings (including `2400` for midnight), so direct subtraction across origin and destination airports reflects time-zone differences.

3. **Benchmark I/O & Projection Asymmetry:** In Phase 3, Pandas reads from the local filesystem whereas Hadoop MapReduce and PySpark read from HDFS; furthermore, Spark DataFrames and Pandas leverage column pruning (reading only `AIRLINE` and `ARRIVAL_DELAY`), while Hadoop Streaming parses full CSV lines in Python.