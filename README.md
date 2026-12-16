# Distributed Graph Analytics: AML fraud rings with GraphFrames

**What we did and why:** see the executed notebook [notebooks/01_eda_preprocessing.ipynb](notebooks/01_eda_preprocessing.ipynb) (data cleaning checks, univariate / bivariate analysis, correlation, preprocessing, graph-level EDA).

Dataset: [IBM Transactions for Anti-Money Laundering](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml), **HI-Small** subset only.

## Layout

> **The data is not in this repository** (the transactions file is 454 MB, above GitHub's 100 MB limit). Download it from Kaggle and rebuild `data/processed/` with the commands under *Reproduce*. Only the small outputs `exchange_rates.csv` and `preprocess_summary.json` are committed.

```
data/raw/                     HI-Small_Trans.csv, HI-Small_accounts.csv, HI-Small_Patterns.txt   (not committed)
data/processed/               GraphFrames-ready Parquet (generated, see below; Parquet not committed)
  vertices.parquet            422,734 rows: id, account_type, balance, total_received, total_sent,
                              in_tx, out_tx, laundering_tx, is_laundering_account, pattern_types, bank/entity info
  edges.parquet               4,487,124 rows: src, dst, amount (USD), timestamp, amount_paid, payment_currency,
                              amount_received, receiving_currency, payment_format, is_laundering, pattern_id, pattern_type
  edges_agg.parquet           647,939 rows: one per (src, dst) pair: tx_count, amount, max_amount, first_ts, last_ts, ...
  self_loops.parquet          591,212 transfers from an account to itself (preserved for audit, excluded from graph algorithms)
  patterns.parquet            3,209 ground-truth laundering transfers in 370 attempts (8 typologies)
  exchange_rates.csv          daily currency -> USD rates (date, currency, usd_rate, observation_count)
  preprocess_summary.json     row counts of every cleaning step
notebooks/01_eda_preprocessing.ipynb   full EDA + preprocessing + graph-level reference statistics (executed)
reports/figures/              PNG charts exported by the notebook
src/preprocess.py             canonical preprocessing implementation (daily USD rates)
preprocess.py                 root-level CLI wrapper for src/preprocess.py
graph_analysis.py             Task 1 graph construction and validation by default; Tasks 2-4 remain selectable for team integration
src/graph_analysis.py         compatibility wrapper for graph_analysis.py
```

## Reproduce

```bash
# 1. download (Kaggle CLI 1.7.x saves single files as "DownloadDataset", so rename afterwards)
kaggle datasets download ealtman2019/ibm-transactions-for-anti-money-laundering-aml -f HI-Small_Trans.csv -p data/raw
#    ... same for HI-Small_accounts.csv and HI-Small_Patterns.txt

# 2. preprocess (~1 min, ~4 GB RAM); either entry point uses the same implementation
python preprocess.py --raw data/raw --out data/processed
# or: python src/preprocess.py --raw data/raw --out data/processed

# 3. EDA notebook (re-runs preprocessing in section 6)
jupyter notebook notebooks/01_eda_preprocessing.ipynb

# 4. Run Task 1 graph construction, schema, row-count, and referential-integrity checks
python graph_analysis.py --tasks 1
# Task 1 is always run; these options also invoke the integrated teammate tasks:
python graph_analysis.py --tasks 2
python graph_analysis.py --tasks 3 --threshold 10000
python graph_analysis.py --tasks 4 --threshold 10000
```

## Task 2: GraphFrames and GraphX comparison

`src/task2_structural_metrics.py` compares the transaction graph (`edges.parquet`) with the counterparty graph (`edges_agg.parquet`). It reports degree metrics and unweighted PageRank for `maxIter` 5, 10, and 20. The Python script runs GraphFrames; its small Scala companion runs native GraphX so the two implementations can be compared.

```bash
python src/task2_structural_metrics.py --data data/processed --out results/task2
```

The command requires `spark-shell` for GraphX. Use `--skip-graphx` to run GraphFrames only. The local walkthrough is [notebooks/02_task2_structural_metrics.ipynb](notebooks/02_task2_structural_metrics.ipynb); the Kaggle version is [notebooks/02_task2_structural_metrics_kaggle.ipynb](notebooks/02_task2_structural_metrics_kaggle.ipynb). Both require the generated Parquet files; they intentionally do not rebuild the raw dataset.

The default is `--tasks 1`. Task 1 writes its checks and schemas to `results/summary.json`; the created GraphFrames are `g` (one edge per retained non-self transfer) and `g_agg` (one edge per directed account pair). Task implementations 2-4 remain in the shared runner but are not invoked by the default Task 1 command.

`pattern_transactions_matched` is counted before self-loop exclusion. Thus 3,209 pattern rows match deduplicated transactions, while 3,198 remain in `edges.parquet` and 11 are in `self_loops.parquet`. The laundering counts reconcile as 5,177 before exclusion = 5,166 graph edges + 11 self-loops.

Python packages: `pandas<3`, numpy, pyarrow, scipy, matplotlib. For Tasks 1–4 use PySpark 4.2.0, `graphframes-py` 0.12.3, and Java 17. Pinning pandas below 3 avoids the PySpark pandas-3 compatibility warning observed in the test environment. The runner resolves the matching JVM package `io.graphframes:graphframes-spark4_2.13:0.12.3` through Spark.

## Key preprocessing decisions

| Issue in raw data | Decision |
|---|---|
| Account numbers repeat across banks | vertex `id = "<bank>_<account>"` |
| Bank codes zero-padded inconsistently (`010`, `0010`, `10`) | strip leading zeros (verified: merges no distinct nodes) |
| 9 exact duplicate rows | dropped |
| 591,212 self-loops (mostly Reinvestment; 11 laundering and 11 pattern-matched) | excluded from graph algorithms; all rows are preserved in `self_loops.parquet`, with counts recorded in both summaries |
| 15 currencies | `amount` = USD via daily mean implied rates; missing currency-days are interpolated |
| No `balance` / `account_type` columns | `account_type` = entity type from `Entity Name`; `balance` = net USD flow (received − sent), a proxy, not a source balance |
| No source account-level laundering label | `is_laundering_account` is derived as 1 if an account sends or receives any labelled laundering transaction |
| Spark cannot read nanosecond Parquet timestamps | written as microseconds, categoricals as strings |

## Load in GraphFrames (Task 1)

```python
from pyspark.sql import SparkSession
from graphframes import GraphFrame

spark = (SparkSession.builder.appName("aml-graphframes")
         .config("spark.jars.packages", "io.graphframes:graphframes-spark4_2.13:0.12.3")
         .config("spark.jars.repositories", "https://repos.spark-packages.org")
         .getOrCreate())
v = spark.read.parquet("data/processed/vertices.parquet")
g     = GraphFrame(v, spark.read.parquet("data/processed/edges.parquet"))      # motifs (per transfer)
g_agg = GraphFrame(v, spark.read.parquet("data/processed/edges_agg.parquet"))  # PageRank / LPA / CC
```

## Reference numbers to check the Spark results against

| Metric | Value |
|---|---|
| Max in-degree / out-degree (transfers) | 1,084 / 168,672 |
| Weakly connected components | 21,785; giant component = 88.0 % of vertices, 99.8 % of laundering accounts |
| Distinct 3-cycles with every hop > 10 k USD | 16, of which 14 are fully laundering |
| CYCLE ground-truth patterns that are 3-hop (with all hops > 10 k) | 9 (6) of 54 |

## Thực nghiệm Scala GraphX và GraphFrames

Xem [thucnghiem/README.md](thucnghiem/README.md) để đối chiếu API Scala, kết quả đầu ra/correctness và runtime trên IBM AML. Thư mục có notebook giải thích, mã workload và các CSV/JSON/plan của study đã lưu. Phạm vi timer, backend thuật toán và trạng thái notebook được ghi rõ trong tài liệu.
