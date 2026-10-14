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
  self_loops.parquet          591,212 transfers from an account to itself (removed from the graph)
  patterns.parquet            3,209 ground-truth laundering transfers in 370 attempts (8 typologies)
  exchange_rates.csv          implied currency -> USD rates
  preprocess_summary.json     row counts of every cleaning step
notebooks/01_eda_preprocessing.ipynb   full EDA + preprocessing + graph-level reference statistics (executed)
reports/figures/              PNG charts exported by the notebook
src/preprocess.py             the preprocessing pipeline (the notebook calls the same code)
```

## Reproduce

```bash
# 1. download (Kaggle CLI 1.7.x saves single files as "DownloadDataset", so rename afterwards)
kaggle datasets download ealtman2019/ibm-transactions-for-anti-money-laundering-aml -f HI-Small_Trans.csv -p data/raw
#    ... same for HI-Small_accounts.csv and HI-Small_Patterns.txt

# 2. preprocess (~1 min, ~4 GB RAM)
python src/preprocess.py --raw data/raw --out data/processed

# 3. EDA notebook (re-runs preprocessing in section 6)
jupyter notebook notebooks/01_eda_preprocessing.ipynb
```

Python packages: pandas, numpy, pyarrow, scipy, matplotlib. For Tasks 1–4: pyspark 3.5 + graphframes (Java 8/11/17).

## Key preprocessing decisions

| Issue in raw data | Decision |
|---|---|
| Account numbers repeat across banks | vertex `id = "<bank>_<account>"` |
| Bank codes zero-padded inconsistently (`010`, `0010`, `10`) | strip leading zeros (verified: merges no distinct nodes) |
| 9 exact duplicate rows | dropped |
| 591 k self-loops (mostly Reinvestment, 11 laundering) | removed from graph, saved separately |
| 15 currencies | `amount` = USD via median implied rates from 72 k cross-currency transfers |
| No `balance` / `account_type` columns | `account_type` = entity type from `Entity Name`; `balance` = net USD flow (received − sent), a proxy |
| Spark cannot read nanosecond Parquet timestamps | written as microseconds, categoricals as strings |

## Load in GraphFrames (Task 1)

```python
from pyspark.sql import SparkSession
from graphframes import GraphFrame

spark = (SparkSession.builder.appName("aml-graphframes")
         .config("spark.jars.packages", "graphframes:graphframes:0.8.3-spark3.5-s_2.12")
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
