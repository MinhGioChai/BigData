# AML EDA, Preprocessing, and Graph Analysis Report

## 1. Purpose and Implementation Status

This report documents the pipeline from raw AML data to GraphFrames-ready graphs, including data-quality checks, EDA, feature-engineering formulas, and observed results. The main implementation sources are the [EDA notebook](../notebooks/01_eda_preprocessing.ipynb), [preprocess.py](../src/preprocess.py), and [graph_analysis.py](../src/graph_analysis.py).

The project uses the **IBM Transactions for Anti-Money Laundering (AML), HI-Small variant**. The observation window spans September 1–18, 2022. The goals are to standardize multi-currency transactions, create consistently identified vertices and edges, and prepare the data for structural analysis and the investigation of suspicious cycles and communities.

**Important distinction about result status:** the notebook has run EDA and local reference calculations using pandas/SciPy. The latest `graph_analysis.py` log ran **Task 1** using Spark/GraphFrames; Tasks 2–4 are implemented but were not included in that run. Therefore, PageRank, Spark motif, SCC, and LPA figures are not reported as Spark-validated results. The graph metrics in the notebook are local reference baselines.

## 2. Input Data and Column Dictionary

### 2.1 `HI-Small_Trans.csv`

Each row represents one transaction. The file contains 5,078,345 rows and 11 fields. The `Account` header appears twice; pandas renames the second column to `Account.1`.

| Source column | Type/meaning | Use |
|---|---|---|
| `Timestamp` | String in `YYYY/MM/DD HH:MM` format, minute resolution | Parse as datetime; use for temporal ordering, date, and hour |
| `From Bank` | Sender bank code, often zero-padded | Read as a string, strip leading zeros, and combine with the account to form `src` |
| `Account` | Sender account, hexadecimal string | Preserve as a string; part of the vertex identifier |
| `To Bank` | Receiver bank code | Read as a string, strip leading zeros, and combine with the account to form `dst` |
| `Account.1` | Receiver account | Preserve as a string |
| `Amount Received` | Amount credited to the receiver | Retain for auditing and comparison; not used instead of normalized `amount` |
| `Receiving Currency` | Currency of `Amount Received` | 15 values; stored as a pandas category |
| `Amount Paid` | Amount debited from the sender | Multiply by the daily USD rate to create `amount` |
| `Payment Currency` | Currency of `Amount Paid` | 15 values; selects the rate used for `amount` |
| `Payment Format` | Payment channel, 7 values | EDA and edge attribute |
| `Is Laundering` | Dataset-provided binary label, 0/1 | Transaction label; 1 means the simulator labeled the transaction as laundering |

Bank codes and account numbers are **identifiers**, not numeric quantities. Reading bank codes as integers drops leading zeros; parsing account identifiers as numbers can corrupt hexadecimal IDs.

### 2.2 `HI-Small_accounts.csv`

Each row represents one account; there are 518,581 rows in total.

| Source column | Meaning | Processed column |
|---|---|---|
| `Bank Name` | Display name of the bank | `bank_name` |
| `Bank ID` | Bank code without zero-padding | `bank_id`, normalized like transaction bank codes |
| `Account Number` | Hexadecimal account number | `account` |
| `Entity ID` | Owning entity identifier | `entity_id` |
| `Entity Name` | Name containing an entity-type prefix and sequence number | `entity_name`; remove the `#<n>` suffix to derive `entity_type`/`account_type` |

`Account Number` is not globally unique: 8 account numbers appear at two different banks. The account key must therefore combine the bank and account number.

### 2.3 `HI-Small_Patterns.txt`

This file is a sequence of labeled blocks rather than a conventional CSV. The tables below explain the block syntax, the parser-generated fields, and the typologies represented in the data.

| Component | Example | Definition |
|---|---|---|
| Block start marker | `BEGIN LAUNDERING ATTEMPT - CYCLE: Max 10 hops` | Begins one documented laundering attempt. The text after the typology is optional generator detail or a size constraint. |
| `<TYPE>` | `CYCLE`, `FAN-OUT` | The attempt's laundering typology. This value becomes `pattern_type`. |
| `<detail>` | `Max 10 hops`, `Max 16-degree Fan-Out`, or empty | Optional constraint recorded in the header. The parser retains the text as `pattern_detail` and extracts the integer after `Max` into `pattern_max_size` when present. |
| Transaction record | 11 comma-separated fields | One transaction belonging to the attempt, in the same field order as `HI-Small_Trans.csv`. Pattern records are laundering-labeled transactions (`Is Laundering = 1`). |
| Block end marker | `END LAUNDERING ATTEMPT - CYCLE` | Closes the current attempt; it is not a transaction row. |
| `pattern_id` | `0`, `1`, `2`, ... | Sequential, zero-based identifier assigned to each block in file order. All transaction rows in a block share the same ID. |
| `pattern_type` | `CYCLE` | Parsed typology name shared by all transaction rows in the block. |
| `pattern_detail` | `Max 10 hops` | Header detail shared by all transaction rows in the block; may be empty. |

| Typology | Graph shape / definition | Attempts | Transactions |
|---|---|---:|---:|
| `CYCLE` | Directed chain returns to its starting account: A → B → … → A. | 54 | 287 |
| `FAN-IN` | Many source accounts send to one destination account. | 40 | 318 |
| `FAN-OUT` | One source account sends to many destination accounts. | 48 | 342 |
| `GATHER-SCATTER` | Many accounts send into a middle account, which then sends to many accounts. | 51 | 716 |
| `SCATTER-GATHER` | One source sends to intermediaries, which forward to a shared destination. | 44 | 626 |
| `BIPARTITE` | A group of source accounts sends to a group of destination accounts. | 49 | 263 |
| `STACK` | A layered pattern with a source group, an intermediate layer, and a destination group. | 43 | 466 |
| `RANDOM` | Transactions move randomly among a small group of accounts. | 41 | 191 |
| **Total** | **8 typologies** | **370** | **3,209** |

| Ground-truth coverage measure | Result | Interpretation |
|---|---:|---|
| All laundering-labeled transactions | 5,177 | Positive transaction labels in the source data |
| Transactions matched to a documented pattern | 3,209 (62.0%) | These labels have a pattern ID and typology |
| Laundering labels without a matched pattern | 1,968 (38.0%) | Known laundering labels, but no documented typology assignment |

The absence of a pattern match does **not** mean that a transaction is normal; it means only that the patterns file does not document its typology.

## 3. Data-Quality Checks and Cleaning Decisions

| Check | Result | Decision |
|---|---:|---|
| Missing values/empty strings in the two CSV files | None | No imputation or missing-row removal |
| Exact duplicate transaction rows | 9; none are laundering | Drop the 9 duplicates |
| Duplicate `(bank, account)` keys in accounts | None | Composite key is suitable as an ID |
| Account numbers reused at different banks | 8 numbers | Do not use account number alone as the vertex ID |
| Inconsistent bank-code zero-padding | 30,528 raw spellings, 30,470 after normalization; accounts contains 30,470 banks | Strip leading zeros; node count remains 515,088 before and after, so distinct accounts are not merged |
| Self-loop transactions | 591,212; 11 are laundering | Store separately for auditing; exclude from graph analysis |
| Labels other than 0/1, non-positive amounts, or paid/received mismatch in same-currency rows | No issue affecting the pipeline was found | Retain the data; currency conversion is handled separately |
| Cross-currency transfers | 72,170 | Preserve both currency columns and create normalized USD `amount` |
| Transaction account missing from accounts | None after normalization | Validate metadata and endpoints when constructing vertices |

A self-loop is defined as the same `bank + account` at both endpoints. Most are `Reinvestment` transactions. They do not represent a flow between two distinct accounts, but are preserved in `self_loops.parquet` so the source records are not lost.

## 4. Preprocessing and Formulas

### 4.1 Timestamp and Identifier Normalization

Timestamps are parsed with the format `%Y/%m/%d %H:%M`. Bank codes are normalized as follows:

```text
normalize_bank(code) = strip leading zeros; use "0" if the result is empty
node_id(bank, account) = bank + "_" + account
```

For example, `03208` and `8000F4580` produce vertex ID `3208_8000F4580`. This prevents both merging accounts with the same account number at different banks and splitting one bank into multiple IDs because of inconsistent padding.

### 4.2 Daily USD Exchange-Rate Estimation

No external FX table is provided. Cross-currency transactions with USD on one side provide implied-rate observations. For a transaction paid in USD and received in foreign currency `c`:

$$r_{c,d} = \frac{\text{amount paid in USD}}{\text{amount received in currency }c}$$

For a transaction paid in foreign currency `c` and received in USD:

$$r_{c,d} = \frac{\text{amount received in USD}}{\text{amount paid in currency }c}$$

Here, `r(c,d)` is USD per unit of currency `c` on date `d`. When multiple observations exist for a currency-date pair, their arithmetic mean is used. USD is fixed at 1.0. Missing dates are filled by linear interpolation; gaps at the start or end use the nearest observed rate. For foreign currencies, `observation_count = 0` indicates an interpolated rate.

Transaction `i` is converted using its payment currency:

$$\text{amount\_usd}_i = \text{amount\_paid}_i \times r_{\text{payment currency}_i,\,date_i}$$

Original amount and currency fields are retained. Fiat rates are stable in the notebook (CV below 2.1%); Bitcoin varies more (CV about 16%), so BTC amounts converted to USD are approximate.

### 4.3 Pattern Matching and Self-Loop Separation

Patterns are joined to transactions using a key containing timestamp, both endpoint bank/account pairs, amount paid, and payment currency. The join is validated as many-to-one. Then:

```text
src = node_id(from_bank, from_account)
dst = node_id(to_bank, to_account)
self_loop = (src == dst)
```

Rows with `src != dst` are written to graph edges; rows with `src == dst` are stored separately. Repeated transfers between the same pair at different times are not dropped: they are valid parallel transactions, not duplicates.

### 4.4 Two Edge Representations

`edges.parquet` retains one row per non-self-loop transaction. It is needed for motif analysis using amount and timestamp.

`edges_agg.parquet` groups by the directed pair `(src, dst)`. For each pair:

```text
tx_count         = number of transactions
amount           = sum of USD amounts
max_amount       = largest individual USD amount
first_ts/last_ts = earliest/latest timestamp
laundering_count = number of laundering transactions
is_laundering    = 1 if laundering_count > 0, else 0
```

The aggregated representation reduces repeated edges and is suitable for PageRank, LPA, and connected components. The per-transaction representation is suitable for motifs involving amount and time.

### 4.5 Vertices and Derived Attributes

A vertex is created only for an account appearing in at least one non-self-loop transaction. Flow totals are:

$$S_v=\sum_{e:src=v} a_e, \qquad R_v=\sum_{e:dst=v} a_e$$

$$B_v=R_v-S_v$$

Here, `a_e` is the USD amount of edge `e`; `S_v` and `R_v` are the total amounts sent and received by vertex `v`. `balance` is `B_v = R_v - S_v`. It **does not exist in the source data**; it is a net-flow proxy over the observation window, not an actual account balance. `account_type` is derived from the prefix of `Entity Name`. `is_laundering_account = 1` when the account touches at least one laundering-labeled transaction retained in the graph.

## 5. Output Files and Column Dictionary

All Parquet files are written for Spark compatibility: timestamps use microsecond precision and pandas categories are converted to strings.

### 5.1 `vertices.parquet` — 422,734 rows

| Column | Meaning |
|---|---|
| `id` | Composite key `<bank_id>_<account>` |
| `account_type` | Entity type derived from `Entity Name` |
| `balance` | USD net-flow proxy = received − sent |
| `total_received` / `total_sent` | Total USD received/sent over non-self-loop edges |
| `in_tx` / `out_tx` | Number of incoming/outgoing transactions |
| `laundering_tx` | Sum of laundering labels over incident edges; this is an incident count, not a count of unique patterns |
| `is_laundering_account` | 1 if `laundering_tx > 0`, otherwise 0 |
| `pattern_types` | Matched typologies for the account, comma-separated; null if no logged pattern applies |
| `bank_id` / `bank_name` | Normalized bank identifier and display name |
| `entity_id` / `entity_name` | Owning entity identifier and source name |

### 5.2 `edges.parquet` — 4,487,124 rows

| Column | Meaning |
|---|---|
| `src` / `dst` | Sender/receiver vertex IDs |
| `amount` | USD amount converted using the daily rate |
| `timestamp` | Transfer time; read by Spark as `timestamp_ntz` |
| `amount_paid` / `payment_currency` | Original amount and currency paid by the sender |
| `amount_received` / `receiving_currency` | Original amount and currency received |
| `payment_format` | Payment channel |
| `is_laundering` | Transaction-level 0/1 label |
| `pattern_id` / `pattern_type` | Matched pattern; null if no mapping exists |

### 5.3 `edges_agg.parquet` — 647,939 rows

| Column | Meaning |
|---|---|
| `src` / `dst` | Unique directed account pair |
| `tx_count` | Number of transactions in the pair |
| `amount` | Total USD amount for the pair |
| `max_amount` | Largest individual transaction in the pair |
| `first_ts` / `last_ts` | Earliest/latest timestamp |
| `laundering_count` | Number of laundering transactions in the pair |
| `is_laundering` | 1 if the pair has at least one laundering transaction |

### 5.4 Other Output Files

| File | Contents |
|---|---|
| `self_loops.parquet` | Transactions where `src == dst`, with the edge schema, retained for auditing |
| `patterns.parquet` | Parsed pattern data: `pattern_id`, `pattern_type`, `pattern_detail`, transaction fields, `src`, `dst`, and `pattern_max_size` |
| `exchange_rates.csv` | One row per date/currency: `date`, `currency`, `usd_rate`, `observation_count` |
| `preprocess_summary.json` | Counts for rows, duplicates, self-loops, labels, patterns, vertices, and edges after processing |
| `results/summary.json` | Results from executed Spark GraphFrames tasks, including schemas and integrity checks |

## 6. Preprocessing Results and Reconciliation Checks

| Metric | Result |
|---|---:|
| Input transactions | 5,078,345 |
| Exact duplicate rows dropped | 9 |
| Self-loops stored separately | 591,212 |
| Non-self-loop transaction edges | 4,487,124 |
| Aggregated directed account pairs | 647,939 |
| Accounts in the source accounts file | 518,581 |
| Vertices with non-self-loop transactions | 422,734 |
| Accounts without graph transactions | 95,847 |
| Original laundering labels | 5,177 |
| Laundering labels retained in edges | 5,166 |
| Laundering labels in self-loops | 11 |
| Parsed/matched pattern transactions | 3,209 across 370 attempts |
| Pattern transactions in graph/self-loops | 3,198 / 11 |
| Laundering accounts | 6,357 (1.50% of vertices) |
| Timestamp range | 2022-09-01 00:00 to 2022-09-18 16:18 |

Reconciliation: `4,487,124 edges + 591,212 self-loops = 5,078,336 transactions after dropping 9 duplicates`. Labels also reconcile: `5,166 + 11 = 5,177`. All 3,209 pattern rows were matched and split into `3,198 + 11`. Spark Task 1 confirmed that row counts match the preprocessing summary, all edge endpoints have vertices, and both per-transfer and per-pair GraphFrames were created.

## 7. EDA Results and Insights

### 7.1 Label Distribution

There are 5,177 laundering transactions among 5,078,336 transactions after duplicate removal, approximately **0.102%**, or about 1 in 980. Given this class imbalance, accuracy alone is not useful; evaluate precision/recall or enrichment relative to the base rate.

Rates use the count and denominator for the relevant group:

$$p_G=100\times\frac{\sum_{i\in G} y_i}{|G|},\qquad
p=100\times\frac{\sum_i y_i}{N}$$

Here, `y_i = is_laundering`; `p_G` is the laundering percentage in group `G`, and `p` is the overall base rate. Group enrichment is `p_G / p`; an enrichment of 1 means the group rate equals the overall rate.

### 7.2 Categorical Variables and Dataset Characteristics

- There are 15 payment/receiving currencies and 7 payment formats. USD accounts for about 37% on each side; Cheque is the most frequent individual format at about 36.7%.
- Account IDs have high cardinality (496,995 sender account values and 420,636 receiver account values), making one-hot encoding inappropriate; in the graph, they become vertices.
- 518,581 accounts belong to 166,207 entities; the median is 1 account/entity, the mean is 3.12, and the maximum is 7,820. There are 30,470 banks; the median is 4 accounts/bank.
- 99.898% of transactions have label 0. Always show the base rate when comparing groups.

### 7.3 Amounts and Outliers

Raw amounts are heavy-tailed. USD amount skewness is 556, falling to 0.27 for `log10(amount)`. The median amount is about USD 891 for normal transactions and USD 5,879 for laundering transactions. A small number of extremely large transactions inflate the mean.

The notebook compares three rules. For USD amount `x`, `IQR = Q3 - Q1`; the raw upper threshold is `Q3 + 1.5 × IQR`. For `z = log10(x)`, the log-IQR thresholds are `Q1(z) - 1.5 × IQR(z)` and `Q3(z) + 1.5 × IQR(z)`. The log-scale z-score rule uses `mean(z) ± 3 × std(z)`. Log thresholds are converted back to USD using `10**threshold`. These rules flag distributional extremes; they do not automatically remove observations.

| Rule | Threshold | Flagged rows | Share of data | Laundering rows flagged |
|---|---|---:|---:|---:|
| IQR on raw amount | `> USD 12,983` | 854,697 | 16.83% | 1,422 (27% of labels) |
| IQR on log10 amount | `< USD 0.82` or `> USD 1,021,336` | 130,194 | 2.56% | 115 |
| `|z| > 3` on log10 amount | `< USD 0.16` or `> USD 6,511,547` | 48,169 | 0.95% | 90 |

![USD amount distribution by label](figures/03_amount_distribution.png)

**Chart insight:** laundering amounts concentrate around USD 10k–20k; their median is higher than that of normal transactions, but not every large transaction is fraudulent. The USD 10,000 threshold retains 36.4% of laundering transactions and 19.0% of normal transactions, yielding about 1.9x enrichment over the base rate. By contrast, a raw-IQR filter would remove 27% of laundering labels. The very large transactions appear to be intentional simulator behavior, so they are retained rather than treated as errors.

The `amount > 10,000` threshold is used for motif/SCC analysis to limit join growth; it does not imply that transactions below the threshold are harmless.

### 7.4 Payment Format, Currency, and Label Association

ACH contains 4,483/5,177 laundering labels (about 87%); its laundering rate is about 0.75%, roughly 7 times the base rate. Reinvestment and Wire have no laundering labels in this observed dataset. These are descriptive associations in simulated data, not evidence of causation.

Currency is generally less associated with laundering than payment format. Saudi Riyal has a laundering rate of about 0.42% (roughly 4 times the base rate). About 97% of cross-currency transfers are self-loops, so removing self-loops also removes most currency-conversion activity from the graph.

### 7.5 Time: Date, Hour, and Weekday

September 1–2 contain a large startup burst. During September 1–10, weekend transaction volume is substantially lower while laundering counts remain relatively high, producing higher rates than weekdays. From September 11 onward, only about 1.1 thousand transactions remain, and more than half are laundering. This is the tail of attempts that began within the observation window, so it is retained to avoid cutting off closing hops in cycles.

Hourly shares are normalized separately for each class (the normal and laundering columns each sum to 100%). About 12.5% of normal transactions occur exactly at 00:00, consistent with a scheduled-payment artifact. Laundering is less concentrated at midnight and rises during working hours, especially around 08:00–19:00.

For date/weekday group `g`, the table computes `transfers(g)=count(rows)` and `laundering(g)=sum(y)`, then applies the rate formula in Section 7.1. The hourly share for class `c` is `100 × count(hour=h, class=c) / count(class=c)`. Since each class has its own denominator, this is the distribution of hour conditional on label, not the laundering rate by hour.

| Weekday | Transactions | Laundering | Calendar dates | Laundering rate |
|---|---:|---:|---|---:|
| Monday | 482,931 | 641 | 05, 12 | 0.133% |
| Tuesday | 482,273 | 637 | 06, 13 | 0.132% |
| Wednesday | 482,871 | 567 | 07, 14 | 0.117% |
| Thursday | 1,597,736 | 889 | 01, 08, 15 | 0.056% |
| Friday | 1,408,958 | 948 | 02, 09, 16 | 0.067% |
| Saturday | 415,730 | 848 | 03, 10, 17 | 0.204% |
| Sunday | 207,837 | 647 | 04, 11, 18 | 0.311% |

Do not interpret Sunday as independently high-risk: each weekday occurs only 2–3 times in the 18-day window, and September 11–18 is laundering-heavy tail data. Weekday is confounded by calendar date and the initial burst.

### 7.6 Banks and Hub Accounts

Bank 70 (Oasis Thrift) ranks first by **number** of outgoing laundering labels (633), but it handles 449,859 transactions through only 15 sending accounts; its laundering rate is 0.141%, close to the transaction base rate. These 15 hubs generate about 10% of all edges and account for all outgoing transactions at bank 70 in the self-loop-filtered data. The largest account sends 168,672 transactions to 14,230 counterparties.

Ranking by rate rather than count gives a different view. For example, Israel Bank #6 (bank 119) has a 0.323% rate; Saudi Arabia Bank #4 has a 0.507% rate but much lower volume. Raw counts favor high-volume banks/hubs, so report rates/enrichment together with sample size.

![Top 10 accounts by out-degree](figures/12_top_out_hubs.png)

**Chart insight:** degree is highly skewed, so the x-axis is logarithmic to show both hubs and the tail. This is transaction out-degree, not PageRank; the largest hubs are not automatically suspicious. Hubs can also flood labels through LPA, so `graph_analysis.py` removes accounts with `out_tx > 1,000` before that step.

### 7.7 Cramér’s V and Correlation

For each categorical feature `X` and label `Y`, the notebook builds a contingency table and calculates chi-square and:

$$V = \sqrt{\frac{\chi^2}{n\,[\min(r,c)-1]}}$$

Here, `r,c` are the contingency-table dimensions and `n` is the number of observations. With over 5 million rows, a tiny p-value does not imply a large effect size. The largest Cramér’s V is date (`0.274`), followed by payment format (`0.074`); amount decile is only `0.035`, weekday `0.019`, and currency about `0.014–0.015`. Date is affected by the startup burst and tail, so it should not be interpreted causally.

The notebook also calculates Spearman correlations between numeric/ranked features. The strongest correlation with the label is `is_ach` (`rho = 0.0739`), followed by log10 USD amount (`0.0227`); all absolute values are below 0.08. Individual-transaction attributes are therefore weak signals, motivating the structural, multi-hop graph analysis.

Spearman correlation is Pearson correlation applied to ranks: `rho = corr(rank(X), rank(Y))`. It is less dependent on numeric distances and is better suited to highly skewed amounts. A value near zero indicates a weak monotonic association; it does not prove independence.

### 7.8 Ground-Truth Patterns

| Typology | Attempts | Transactions | Median transactions/attempt | Median accounts |
|---|---:|---:|---:|---:|
| CYCLE | 54 | 287 | 4 | 4 |
| GATHER-SCATTER | 51 | 716 | 14 | 15 |
| BIPARTITE | 49 | 263 | 4 | 8 |
| FAN-OUT | 48 | 342 | 7 | 8 |
| SCATTER-GATHER | 44 | 626 | 14 | 9 |
| STACK | 43 | 466 | 10 | 15 |
| RANDOM | 41 | 191 | 3 | 4 |
| FAN-IN | 40 | 318 | 8 | 9 |

![Attempts by typology](figures/06_pattern_types.png)

**Chart insight:** attempt counts are fairly similar across typologies, while transaction counts differ substantially due to their structures and lengths. Pattern labels provide shape-aware ground truth, but cover only 62% of laundering labels; a transaction without a logged pattern must not be treated as normal.

The 54 CYCLE patterns range from 2 to 12 hops. Only 9 are exactly 3-hop cycles; only 6 of those have every hop above USD 10,000. Therefore, this 3-node motif and threshold have a low recall ceiling for the documented CYCLE attempts.

![CYCLE pattern lengths](figures/07_cycle_lengths.png)

## 8. Graph-Level EDA and Formulas

### 8.1 Size and Density

For `V = 422,734` vertices, `E = 4,487,124` transactions, and `E_a = 647,939` directed pairs:

```text
g     : one edge per transaction; used for amount, timestamp, and motifs
g_agg : one edge per directed src-dst pair; used for PageRank, LPA, and CC
```

The mean transactions per pair are `E/E_a = 6.93`. Directed-pair density is `E_a / [V(V-1)] = 3.63e-6`. Mean transaction out-degree is `E/V = 10.61`. Reciprocity (directed pairs with a reverse pair divided by all directed pairs) is 1.14%.

For directed pair set `P`, reciprocity is `100 × |{(u,v) ∈ P : (v,u) ∈ P}| / |P|`. Each direction is counted as a separate pair in both numerator and denominator.

### 8.2 Degree, Counterparties, and Hubs

- In/out-degree on `g` counts **transactions**, including repeated transactions between the same pair.
- In/out-degree on `g_agg` counts **distinct counterparties**.
- The notebook’s total degree is `in_degree + out_degree`.
- 99.9% of accounts have at most 64 incoming and 157 outgoing transactions. Fifteen accounts have out-degree above 1,000 and send 10% of all edges.
- Largest hub: `70_100428660`, with 168,672 outgoing transactions, 14,230 counterparties, and 1,084 incoming transactions.

For each measure, the CCDF is `P(degree >= k) = count(accounts with degree >= k) / count(accounts with degree > 0)`; degree-zero accounts are not shown on the log-log plot. Logarithmic axes expose the heavy tail without letting the largest hubs dominate the visualization.

![Degree CCDF](figures/08_degree_ccdf.png)

**Chart insight:** the CCDF shows `P(degree >= k)` on two logarithmic axes. The long tail indicates that a small number of accounts have extreme activity. Comparing transaction degree with distinct-counterparty degree reveals accounts whose high transaction degree comes mainly from repeated transfers to a small set of counterparties.

### 8.3 Weakly Connected Components

The notebook uses `scipy.sparse.csgraph.connected_components` with `directed=True, connection="weak"`, which ignores edge direction when determining connectivity. It finds 21,785 WCCs. The largest contains 372,089 accounts (88.02%) and 6,342/6,357 laundering accounts (99.8%). Outside the giant component are 50,645 accounts and only 15 laundering accounts.

![WCC sizes](figures/11_wcc_sizes.png)

**Chart insight:** the graph has one giant component and many small components. A WCC indicates weak connectivity, not that all accounts in the component participate in fraud. This is a baseline for comparison with Spark Connected Components, not a fraud-ring detector.

### 8.4 Reference 3-Cycle Motif

The notebook filters transactions to `amount_usd > 10,000` and collapses multiple transfers on the same pair into one directed pair. Binary matrix `B[i,j]=1` if at least one qualifying transfer exists from `i` to `j`. The number of directed 3-cycles with three distinct vertices is:

$$N_{3cycle}=\frac{1}{3}\sum_{i,j} (B^2)_{ij} B_{ij}$$

Division by 3 removes the three rotations of the same cycle. Matrix `L` is constructed similarly, but a pair is active only if at least one laundering transfer exists; substituting `L` for `B` counts cycles where each hop can be represented by a laundering transfer. This counts account triples, not combinations of parallel transactions.

Reference result: the threshold retains 786,196 transactions (17.5% of edges) across 136,305 pairs. There are **16** distinct 3-cycles, of which **14** have laundering labels on every hop (87.5%).

![3-cycle motif hits](figures/13_motif_3cycle_hits.png)

**Chart insight:** 14/16 baseline motif hits are fully labeled as laundering. This is notable enrichment, but the absolute number is small and does not imply high recall: only 6 documented 3-hop CYCLE patterns meet the threshold. Triangles from other typologies or unlabeled cycles may also occur.

## 9. `graph_analysis.py`: Methods by Task

The script defaults to `--tasks 1`; Task 1 always runs. The latest run used Spark 4.2.0/Java 17, completed in about 32 seconds, and wrote to [results/summary.json](../results/summary.json).

### Task 1 — Graph Construction (Run in Spark)

The script reads the required Parquet files, validates required columns and verifies that `src`/`dst` types match `vertices.id`. It creates `g` per transaction and `g_agg` per directed pair. It checks row counts against `preprocess_summary.json`, uses anti-joins to verify that no edge endpoints are missing, and records schemas and the laundering-account base rate. Results: 422,734 vertices, 4,487,124 edges, and 647,939 aggregated edges; the integrity check **passed** with no dangling endpoints.

### Task 2 — Degree and PageRank (Implemented; Not in the Latest Run)

Degree is computed using GraphFrames `inDegrees`/`outDegrees`; statistics include min, approximate median, mean, p99, and max. The degree distribution is grouped into powers-of-two buckets `[2^k, 2^(k+1))`. In/out-degree top lists describe transaction activity.

PageRank runs on `g_agg` with `resetProbability=0.15` and `maxIter=10` (damping `d=0.85`). The standard form is:

$$PR(v)=\frac{1-d}{|V|}+d\sum_{u\to v}\frac{PR(u)}{outDegree(u)}$$

PageRank measures relative importance from link structure, not probability of criminal activity. The script also measures the laundering-account rate in the top 10/top 100 and compares it with the 1.50% base rate; these results are not present in the Task 1 run.

### Task 3 — 3-Cycle Motifs (Implemented; Not Run in Spark in the Latest Log)

The script filters USD edges above `threshold` before calling GraphFrames `find` for `(a)->(b)->(c)->(a)`. It canonicalizes rotations by starting at the smallest account ID, so the same cycle is not counted three times. The output records raw motif rows (which may include rotations and parallel-edge combinations), distinct cycles, whether every hop is laundering, temporal ordering, and maximum total USD.

Temporal ordering is checked with `e1.timestamp <= e2.timestamp <= e3.timestamp`. Ground truth is compared with CYCLE attempts that have exactly 3 hops, 3 accounts, and every hop above threshold. The script also includes a 2-hop `A->B->A` extension. Spark metrics must be collected by running Tasks 2 and 3.

### Task 4 — CC, SCC, and LPA (Implemented; Not Run in Spark in the Latest Log)

- **Connected Components:** runs on `g_agg`; edge direction does not affect connectivity for this component analysis. It measures the largest component and the proportion of laundering accounts inside it.
- **Strongly Connected Components:** runs on edges above the threshold. SCCs with at least 2 accounts are reported as groups with directed paths in both directions; they are ring candidates, not necessarily one simple cycle. The script summarizes transfers, laundering labels, amounts, and patterns inside each SCC and compares them with pattern attempts.
- **Ring feeders/exits:** counts transactions between accounts outside an SCC ring and accounts inside it, separating inflows and outflows.
- **Label Propagation:** runs on the account-pair graph after removing hubs with `out_tx > 1,000`, using `maxIter=5`. Each community is summarized by size, laundering-account count, rate, and enrichment.

The script’s “community worth reviewing” heuristic requires 3–50 accounts and a laundering-account rate of at least 50%; it narrows the investigation set and is not an automated conclusion. Pattern recovery requires all attempt accounts that remain in the graph to belong to one eligible group.

For community `C`, `laundering_rate(C) = laundering_accounts(C) / accounts(C)` and `enrichment(C) = laundering_rate(C) / base_rate_accounts`. The code rounds rates/enrichment for reporting. A pattern attempt is recovered when the group-label count among its accounts remaining in the graph is 1 and that group meets the eligibility criteria. This is a pattern-recovery rate, not transaction-classification accuracy.

## 10. Interpretation Limits and Next Steps

1. This is simulated data, and its labels are simulator ground truth; findings should not be generalized directly into real-world business rules.
2. Logged pattern typologies cover only 62% of laundering transactions. `pattern_id = null` does not mean a transaction is normal.
3. `amount_usd` uses internally implied exchange rates; Bitcoin is especially unstable. The USD 10k threshold is an empirical join-pruning choice that reduces recall.
4. `balance` is a net-flow proxy, not a real balance. `is_laundering_account` means an account touched a labeled transaction; it is not a finding of guilt.
5. The data contains an initial burst, a late-window tail, and extreme hubs. Weekday, raw bank counts, PageRank, and LPA must be interpreted in the context of volume and graph structure.
6. Run Tasks 2–4 and save their Spark outputs before reporting PageRank, GraphFrames motifs, SCC, or LPA as official distributed results. The pandas/SciPy notebook baselines are for cross-checking only.

## 11. Reproduction

From the repository root, with the dependencies described in the README installed:

```bash
python src/preprocess.py --raw data/raw --out data/processed
python src/graph_analysis.py --data data/processed --out results --tasks 1
```

To run Tasks 1–4 (Tasks 2–4 require more resources; compatible Spark/GraphFrames and Java are required):

```bash
python src/graph_analysis.py --data data/processed --out results --tasks 1,2,3,4 --threshold 10000
```

Additional parameters include `--top`, `--hub-threshold`, `--scc-iter`, `--lpa-iter`, `--max-community`, `--memory`, and `--partitions`. After running all tasks, update the Task 2–4 results from the new CSV/summary files in `results/`; do not substitute notebook baselines for Spark results.
