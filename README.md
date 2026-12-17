# Chicago Food Inspections: Spark Lakehouse Pipeline

Big Data Engineering with Apache Spark · Fatma Mamdouh (202202095)

`CSV (raw) → Parquet (partitioned by year) → Bronze Delta → Silver Delta → Gold Delta`

Everything is in one notebook, `chicago_food_inspections.ipynb`, whose sections match the assignment:

| Section | Content |
|---|---|
| 0 | Setup: Spark 3.5.3 + Delta Lake 3.2.1, paths and helper functions |
| 1 | Dataset download (date recorded) and header check |
| 2 | CSV with an explicit schema → Parquet partitioned by `inspection_year`; 3 queries on CSV vs Parquet; snappy / gzip / zstd |
| 3 | Bronze, Silver (cleaning, deduplication, parsed violations), data-quality rules with quarantine, Gold tables; Delta APPEND, MERGE, time travel, schema evolution, history, CHECK constraints, RESTORE |
| 4 | KPIs, outcome analysis, violation patterns, charts |
| 5 | Three date-based batches loaded idempotently with MERGE; partition pruning, caching and broadcast join with `explain("formatted")` |
| 6 | Saves all evidence to `results/` |

## Dataset

City of Chicago Food Inspections (`4ijn-s7e5`), full dataset, downloaded by the notebook on **2026-12-17**:
https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD
(320,014 rows, inspection dates 2010-01-04 to 2026-12-16, 341.6 MB).
The dataset and all generated Parquet/Delta data are **not** in this repository (see `.gitignore`).

## How to run

**Google Colab (recommended):** open `chicago_food_inspections.ipynb` in Colab → *Runtime → Run all* (about 15–20 minutes). The first cell installs the packages and the notebook downloads the CSV itself.

**Locally** (needs Java 8/11/17 and Python 3.9+):

```bash
pip install -r requirements.txt
jupyter notebook chicago_food_inspections.ipynb   # then Run All
```

If the download fails, save the CSV manually as `project_data/raw/food_inspections.csv` and run again.

## Configuration

All configuration is at the top of the notebook sections:

- **Spark session** (section 0): `local[*]`, driver memory 6 GB, `spark.sql.shuffle.partitions=8`, `spark.sql.legacy.timeParserPolicy=CORRECTED`, Delta SQL extension and catalog.
- **Paths** (section 0): `project_data/raw`, `project_data/parquet`, `project_data/lake` (generated, ignored by Git); `results/` (evidence).
- **Parquet** (2.2): codecs `snappy`, `gzip`, `zstd`; partition column `inspection_year`.
- **Data-quality rules** (3.3): `CRITICAL` (row → `silver_quarantine`) and `WARNING` (row flagged in `dq_warnings`); results appended to `dq_results`.
- **Batches** (5.1): B1 2010–2016 (initial load), B2 2017–2020, B3 2021–today; MERGE key `inspection_id`, change detection with `row_hash`.

## Outputs (`results/`)

| File | Content |
|---|---|
| `storage_comparison.csv`, `query_times_csv_vs_parquet.csv`, `compression_query_times.csv` | Section 2 measurements |
| `plan_q2_csv.txt`, `plan_q2_parquet.txt` | Query plans, CSV vs Parquet |
| `dq_results.csv`, `schema_*.txt` | Data-quality results and table schemas |
| `delta_history_demo.csv` | `DESCRIBE HISTORY` of the Delta operations demo |
| `gold_*.csv`, `kpis.csv`, `figures/*.png` | Analysis tables, KPIs and charts |
| `batch_log.csv` | Incremental batch runs, including the idempotent rerun |
| `optimisation_times.csv`, `plan_pruning_*.txt`, `plan_caching_cached.txt`, `plan_join_*.txt` | Section 5 optimisation evidence |
| `metrics.json` | All measurements in one file |

The full write-up is in `Spark_Lakehouse_Report_Fatma_Mamdouh.pdf`.
