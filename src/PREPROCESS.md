# What `preprocess.py` does

`src/preprocess.py` turns the three raw IBM AML **HI-Small** files into clean tables that Spark **GraphFrames** can load directly: one table of **vertices** (accounts) and one of **edges** (money transfers). It is the single source of truth for all cleaning. The EDA notebook calls the same functions, so the two never disagree.

```bash
python src/preprocess.py --raw data/raw --out data/processed     # ~1 minute, ~4 GB RAM
```

Both arguments are optional; the defaults are `data/raw` and `data/processed` relative to the project root.

---

## 1. Inputs and outputs at a glance

```
data/raw/HI-Small_Trans.csv      (5,078,345 transfers) ─┐
data/raw/HI-Small_accounts.csv   (518,581 accounts)    ─┼─▶ preprocess.py ─▶ data/processed/
data/raw/HI-Small_Patterns.txt   (370 laundering        ─┘
                                  attempts)
```

| Output file | Rows | One row = | Used for |
|---|---|---|---|
| `vertices.parquet` | 422,734 | one account | GraphFrame **vertices** |
| `edges.parquet` | 4,487,124 | one transfer between two different accounts | GraphFrame **edges** for motif finding (needs per-transfer amount and time) |
| `edges_agg.parquet` | 647,939 | one (sender, receiver) pair, all its transfers merged | lighter edges for PageRank, LPA, Connected Components |
| `self_loops.parquet` | 591,212 | one transfer where an account pays itself | removed from the graph, kept for traceability |
| `patterns.parquet` | 3,209 | one transfer from the patterns file | ground truth for checking motif / community results |
| `exchange_rates.csv` | 15 | one currency and its USD rate | audit trail of the currency conversion |
| `preprocess_summary.json` | – | row counts of every step | quick check that a re-run gives the same numbers |

---

## 2. The pipeline, step by step

`run()` calls the functions below in this order.

```
load_transactions ─┐
load_accounts ─────┼─▶ implied_usd_rates ─▶ build_edges ─▶ aggregate_edges
load_patterns ─────┘                            │
                                                └──────────▶ build_vertices ─▶ integrity checks ─▶ write files
```

### Step 1: `load_transactions()`: read and type the transfers

* Reads `HI-Small_Trans.csv` with the **bank and account columns as text**. With default settings pandas would read bank codes as numbers and lose their leading zeros.
* Renames the columns to short snake_case names. The CSV has two columns both called `Account`, so explicit names avoid confusion: `from_account` and `to_account`.
* Parses `timestamp` with the exact format `YYYY/MM/DD HH:MM`.
* Normalises bank codes with `normalize_bank()` (see below).
* Stores currencies and payment format as `category` and the label as `int8`, which roughly halves memory use.

### Step 2: `load_accounts()`: read the account owners

**Why this file is needed.** The transactions file only contains codes: a bank code and an account number for the sender and the receiver. It says nothing about *who* owns an account. `HI-Small_accounts.csv` is the lookup table that does, with one row per account (518,581 rows):

| Raw column | Example | Meaning |
|---|---|---|
| `Bank Name` | `Sappo Cooperative Bank` | name of the bank holding the account |
| `Bank ID` | `3208` | bank code, the same code as `From Bank` / `To Bank` in the transactions (without the zero padding) |
| `Account Number` | `8000F4580` | the account number |
| `Entity ID` | `8008EEA70` | the owner (one owner can have many accounts, up to 7,820) |
| `Entity Name` | `Partnership #2` | owner type + a sequence number |

**What the function does, line by line**

1. **Read everything as text** (`dtype=str`). All five columns are names or identifiers, nothing to calculate with.
2. **Rename the columns** to `bank_name`, `bank_id`, `account`, `entity_id`, `entity_name`.
3. **Normalise `bank_id`** with the same `normalize_bank()` used for the transactions. This file has no leading zeros today, so this is a safety measure: both files always go through the *same* rule, so their codes are guaranteed to match.
4. **Extract the owner type** from the name with the regular expression `\s*#\d+$`, which means "optional spaces, a `#`, digits, at the end of the text". Removing that part leaves only the type:

   | `entity_name` | → `entity_type` | Accounts |
   |---|---|---|
   | `Partnership #2` | Partnership | 189,683 |
   | `Corporation #33520` | Corporation | 172,351 |
   | `Sole Proprietorship #50438` | Sole Proprietorship | 149,048 |
   | `Country #…` | Country | 6,692 |
   | `Individual #…` | Individual | 740 |
   | `Direct #…` | Direct | 67 |

   The number is just a counter and carries no meaning, while the type is useful. It later becomes the vertex attribute **`account_type`** that the assignment asks for (vertices = `id, account_type, balance`).
5. **Build the vertex id** with `node_id()`: `bank_id + "_" + account`. It is identical to the id built for the transactions, which is what lets the two files be joined.

**One row before and after**

```
raw:    Sappo Cooperative Bank, 3208, 8000F4580, 8008EEA70, Partnership #2

after:  bank_name   = Sappo Cooperative Bank
        bank_id     = 3208
        account     = 8000F4580
        entity_id   = 8008EEA70
        entity_name = Partnership #2
        entity_type = Partnership          <- new
        id          = 3208_8000F4580       <- new, the vertex id
```

**Where the result is used.** Nothing is joined yet. The table is passed to `build_vertices()` (Step 7), which looks up every account that appears in a transfer by its `id` and copies its owner information onto the vertex. For example, the transfer `03208, 8000F4580 → …` gets its sender id `3208_8000F4580`, which finds the row above, so the sender vertex gets `account_type = Partnership` and `bank_name = Sappo Cooperative Bank`.

Why `id` combines bank and account: account number `80A7FD400` exists at two banks with two different owners, a Partnership at bank 28248 and a Corporation at bank 27755. The ids `28248_80A7FD400` and `27755_80A7FD400` keep them apart. Step 7 also checks that every `id` is unique in this table and stops with an error if not.

### Step 3: `load_patterns()`: parse the ground-truth file

`HI-Small_Patterns.txt` is not a CSV. It is a list of blocks:

```
BEGIN LAUNDERING ATTEMPT - FAN-OUT:  Max 16-degree Fan-Out
2022/09/01 00:06,021174,800737690,012,80011F990,2848.96,Euro,2848.96,Euro,ACH,1
...
END LAUNDERING ATTEMPT - FAN-OUT
```

The parser reads it line by line:
* On a `BEGIN` line it opens a new attempt with the next `pattern_id` (0, 1, 2, …) and reads the **type** (`FAN-OUT`) and **detail** (`Max 16-degree Fan-Out`) with a regular expression.
* Each transaction line is split into the usual 11 fields and tagged with the current `pattern_id` / `pattern_type`.
* `END` lines and blank lines are skipped.

It also extracts `pattern_max_size` (the number in the detail, e.g. 16) and builds `src` / `dst` ids. Result: 3,209 transfers in 370 attempts across 8 typologies.

### The two identifier helpers

| Function | What it does | Why |
|---|---|---|
| `normalize_bank()` | Strips leading zeros: `010`, `0010` → `10` (an all-zero code becomes `0`) | The transactions file pads bank codes inconsistently, and the accounts file doesn't pad them at all. Without this, the same bank has several spellings and nothing joins to the accounts file. |
| `node_id()` | Joins bank and account: `"3208" + "_" + "8000F4580"` → `3208_8000F4580` | 8 account numbers exist at two different banks, so the account number alone would merge different accounts. |

We checked that normalising merges no distinct accounts: 515,088 distinct ids before and after.

### Step 4: `implied_usd_rates()`: work out exchange rates

The data has 15 currencies and no exchange-rate table. But some transfers pay in one currency and receive in another, and they record both amounts, so each one reveals a rate. For example, paying 2,002.72 USD and receiving 1,709.12 Euro means 1 Euro = 1.1718 USD.

* Keeps the cross-currency transfers that have **USD on one side**.
* Computes the implied rate of the other currency in USD for each of them.
* Takes the **median** per currency (robust to rounding noise) and sets USD = 1.0.
* Raises an error if any payment currency ends up without a rate, so the conversion never silently produces missing values.

### Step 5: `build_edges()`: clean the transfers

In order:

1. **Drops exact duplicates**: 9 rows identical in every field, none laundering.
2. **Builds `src` and `dst`** ids for sender and receiver.
3. **Adds `amount` in USD**: `amount_paid × rate of payment_currency`. The original amounts and currencies are kept as separate columns.
4. **Attaches the ground truth.** Each transfer is matched to the patterns file on (timestamp, sender bank & account, receiver bank & account, amount paid, payment currency). Matches get a `pattern_id` / `pattern_type`; everything else gets null. `validate="many_to_one"` makes pandas raise an error if a pattern row ever matched more than one transfer. All 3,209 match exactly once.
5. **Separates self-loops** (`src == dst`, an account paying itself; 591,212 rows, 11 of them laundering). They don't move money between accounts, would inflate degree and PageRank, and could create fake cycle matches. They are returned separately rather than deleted.
6. **Returns** the edges sorted by time, the self-loops, and a dictionary of row counts.

### Step 6: `aggregate_edges()`: one edge per account pair

Many accounts pay each other repeatedly (about 7 transfers per pair on average). This step merges all transfers from A to B into one row:

| Column | Meaning |
|---|---|
| `tx_count` | number of transfers from `src` to `dst` |
| `amount` | total USD |
| `max_amount` | largest single transfer (`max_amount > 10000` means at least one transfer passes the motif threshold) |
| `first_ts`, `last_ts` | first and last transfer |
| `laundering_count`, `is_laundering` | how many transfers are laundering, and whether any is |

4.49 M transfers become 648 k pairs, a graph about 7× smaller for the iterative algorithms.

### Step 7: `build_vertices()`: one row per account

* Takes every account that **sends or receives at least one non-self transfer**. 95,847 accounts from the accounts file are left out: 3,493 never transfer at all, and the rest only ever pay themselves.
* Computes per account: `in_tx`, `out_tx` (number of transfers), `total_received`, `total_sent` (USD).
* **`balance` = `total_received − total_sent`.** The dataset has no real balances, so this net flow over the 18 days is a **proxy**.
* `laundering_tx` counts the laundering transfers the account took part in. `is_laundering_account = 1` if there is at least one. This flag is broad: big hubs get 1 just by touching one laundering transfer.
* `pattern_types` lists the typologies the account appears in (e.g. `CYCLE`), or null.
* Joins owner information from the accounts file: `account_type`, `bank_id`, `bank_name`, `entity_id`, `entity_name`.
* Raises an error if (bank, account) is not unique in the accounts file.

### Step 8: integrity checks and writing

Before writing anything, `run()` asserts that:
* every edge's `src` and `dst` exists in the vertex table, and
* every vertex found its owner in the accounts file (`account_type` not null).

If either fails, the script stops instead of writing a broken graph.

Files are written with `to_spark_parquet()`, which fixes two pandas/Spark incompatibilities:
* timestamps are stored in **microseconds** (Spark 3.x cannot read pandas' default nanoseconds);
* pandas `category` columns are stored as plain strings.

Finally it writes `exchange_rates.csv` and `preprocess_summary.json` and prints the summary.

---

## 3. Expected summary (`preprocess_summary.json`)

A correct run on HI-Small prints exactly these numbers:

| Key | Value | Meaning |
|---|---|---|
| `raw_transactions` | 5,078,345 | rows in the transactions file |
| `exact_duplicates_dropped` | 9 | duplicate rows removed |
| `pattern_transactions_matched` | 3,209 | patterns-file transfers found in the transactions file (all of them) |
| `self_loops_removed` | 591,212 | transfers where an account pays itself |
| `self_loop_laundering` | 11 | laundering transfers among the self-loops |
| `edges` | 4,487,124 | transfers in the graph |
| `laundering_edges` | 5,166 | laundering transfers in the graph (5,166 + 11 = all 5,177 labels) |
| `accounts_in_file` | 518,581 | rows in the accounts file |
| `vertices` | 422,734 | accounts in the graph |
| `accounts_without_transfers` | 95,847 | accounts left out (no transfers, or only self-transfers) |
| `aggregated_edges` | 647,939 | distinct (sender, receiver) pairs |
| `laundering_accounts` | 6,357 | vertices with at least one laundering transfer |
| `patterns` / `pattern_transactions` | 370 / 3,209 | laundering attempts / their transfers |
| `time_min` / `time_max` | 2022-09-01 00:00 / 2022-09-18 16:18 | time range of the edges |

---

## 4. Things to know before changing it

* **Always read IDs as text.** Bank codes and account numbers are identifiers, not numbers.
* **Keep `normalize_bank()` on both sides.** The transactions and the accounts file must be normalised the same way, or the joins break.
* **`amount` is USD; `amount_paid` / `amount_received` are not.** Use `amount` for thresholds, sums and statistics.
* **`pattern_id` is null for most laundering transfers too.** Only 62 % of laundering transfers belong to a documented attempt. Use `is_laundering` to decide whether a transfer is laundering.
* **The notebook depends on these functions.** `notebooks/01_eda_preprocessing.ipynb` imports this module (`import preprocess as pp`), so renaming a function breaks the notebook.
* **To load the outputs in Spark:**

```python
v = spark.read.parquet("data/processed/vertices.parquet")
g     = GraphFrame(v, spark.read.parquet("data/processed/edges.parquet"))      # motifs
g_agg = GraphFrame(v, spark.read.parquet("data/processed/edges_agg.parquet"))  # PageRank / LPA / CC / SCC
```
