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
src/PREPROCESS.md             step-by-step explanation of what preprocess.py does
src/graph_analysis.py         Tasks 1-4 on Spark GraphFrames (degrees, PageRank, motifs, CC, SCC, LPA)
results/                      CSV tables + summary.json written by graph_analysis.py
requirements.txt              Python packages (EDA + Spark)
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

# 4. Graph analysis, Tasks 1-4 (~8 min on a 16-core laptop)
py -3.12 -m venv .venv
.venv/Scripts/python -m pip install -r requirements.txt
.venv/Scripts/python -m pip install --no-deps graphframes-py==0.9.3
.venv/Scripts/python src/graph_analysis.py                 # options: --tasks 2,3  --threshold 10000  --memory 8g
```

Spark notes:
* **PySpark 3.5.9 on Python 3.12 and Java 8** (PySpark 4 needs Java 17; PySpark 3.5 does not support Python 3.13). `setuptools` is required because `pyspark.ml` still imports `distutils`.
* **GraphFrames 0.9.3** (`io.graphframes:graphframes-spark3_2.12`). On the first run the JAR is downloaded into `~/.ivy2/jars`. After that, the script puts it directly on the driver classpath. In local mode this avoids Spark copying the JAR, which on **Windows** would fail without Hadoop's `winutils.exe`. If the first download fails for that reason, download the JAR from Maven Central into `~/.ivy2/jars` or pass `--jar <path>`.
* The `HADOOP_HOME and hadoop.home.dir are unset` warnings on Windows are harmless: results are written with pandas, not Spark.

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

## Graph analysis results (`src/graph_analysis.py`)

`g = GraphFrame(vertices, edges)` (one edge per transfer, used for motifs) and `g_agg = GraphFrame(vertices, edges_agg)` (one edge per account pair, used for PageRank, CC and LPA). All numbers below come from the Spark run (`results/summary.json`). Every one that the EDA notebook also computes with pandas/scipy matches it exactly.

| Task | Result |
|---|---|
| 1. Construction | 422,734 vertices, 4,487,124 edges (647,939 account pairs); counts and referential integrity checked |
| 2. Degrees | median in/out degree 3 / 2 transfers; max 1,084 / 168,672; 15 hub accounts (> 1,000 outgoing transfers, all at bank 70) send 10 % of all transfers |
| 2. PageRank (0.15, 10 iter) | #1 is the largest hub; the rest of the top 10 are "collector" accounts receiving from 50–80 distinct senders and sending almost nothing. Laundering-account rate in the top 100: 10 % (6.6× the 1.5 % base rate) |
| 3. Motif A→B→C→A, every hop > 10 k USD | 588 motif rows → **16 distinct cycles, 14 fully laundering (87.5 %)**; 15 have a time-ordered path. Finds 7 of the 9 documented 3-hop cycles |
| 3. Extension A→B→A | 23 distinct 2-cycles, 16 fully laundering; finds 11 of the 14 documented 2-hop cycles |
| 4a. Connected Components | 21,785 components; the giant one holds 88.0 % of accounts and 99.8 % of laundering accounts, so CC alone cannot isolate rings |
| 4b. Strongly Connected Components (> 10 k graph) | **34 rings, 148 accounts, 90.5 % laundering accounts (60× base)**; 79 % of the transfers inside rings are laundering; **31 of 54 documented cycles** recovered (vs 7 by the 3-node motif) |
| 4c. Ring feeders / exits | 109 feeder accounts; only 3.8 % of transfers into rings and 2.5 % out of rings are laundering, so the rings are largely isolated |
| 4d. Label Propagation (5 iter, hubs removed) | 144 suspicious communities (3–50 accounts, ≥ 50 % laundering accounts, up to 66× enrichment) holding 616 laundering accounts (9.7 % of all) |

Output tables in `results/`: `task2_degree_stats`, `task2_degree_distribution`, `task2_top_out_degree`, `task2_top_in_degree`, `task2_pagerank_top`, `task3_cycles`, `task4_scc_rings`, `task4_scc_pattern_recovery`, `task4_ring_feeders`, `task4_lpa_suspicious_communities`, `task4_lpa_pattern_recovery` (all `.csv`), plus `summary.json`.
