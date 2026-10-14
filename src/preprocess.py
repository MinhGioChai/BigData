"""
Preprocessing of the IBM AML "HI-Small" dataset into GraphFrames-ready tables.

Raw inputs (data/raw):
    HI-Small_Trans.csv     5,078,345 transactions (Is Laundering label)
    HI-Small_accounts.csv  518,581 accounts with bank / entity metadata
    HI-Small_Patterns.txt  370 labelled laundering attempts (8 typologies)

Outputs (data/processed, Parquet, Spark-compatible microsecond timestamps):
    vertices.parquet       id, account_type, balance, ... (GraphFrame vertices)
    edges.parquet          src, dst, amount, timestamp, ... (one row per transfer)
    edges_agg.parquet      src, dst, tx_count, amount, ... (one row per account pair)
    self_loops.parquet     transfers where src == dst (removed from the graph)
    patterns.parquet       ground-truth laundering pattern transactions
    exchange_rates.csv     implied currency -> USD rates used for `amount`
    preprocess_summary.json

Usage:
    python src/preprocess.py --raw data/raw --out data/processed
"""
import argparse
import json
import re
from pathlib import Path

import numpy as np
import pandas as pd

PREFIX = "HI-Small"

TX_COLUMNS = [
    "timestamp", "from_bank", "from_account", "to_bank", "to_account",
    "amount_received", "receiving_currency", "amount_paid", "payment_currency",
    "payment_format", "is_laundering",
]
TX_KEY = ["timestamp", "from_bank", "from_account", "to_bank", "to_account",
          "amount_paid", "payment_currency"]


# --------------------------------------------------------------------------- #
# Loading
# --------------------------------------------------------------------------- #
def normalize_bank(bank: pd.Series) -> pd.Series:
    """Bank IDs are zero-padded in the transactions file ('010') but not in the
    accounts file ('10'); strip leading zeros so both sides join."""
    return bank.str.lstrip("0").replace("", "0")


def node_id(bank: pd.Series, account: pd.Series) -> pd.Series:
    """Account numbers are only unique within a bank (8 numbers are reused
    across two banks), so a vertex is identified by bank + account."""
    return bank + "_" + account


def load_transactions(raw: Path) -> pd.DataFrame:
    tx = pd.read_csv(
        raw / f"{PREFIX}_Trans.csv",
        dtype={"From Bank": str, "Account": str, "To Bank": str, "Account.1": str},
    )
    tx.columns = TX_COLUMNS
    tx["timestamp"] = pd.to_datetime(tx["timestamp"], format="%Y/%m/%d %H:%M")
    tx["from_bank"] = normalize_bank(tx["from_bank"])
    tx["to_bank"] = normalize_bank(tx["to_bank"])
    for col in ["receiving_currency", "payment_currency", "payment_format"]:
        tx[col] = tx[col].astype("category")
    tx["is_laundering"] = tx["is_laundering"].astype("int8")
    return tx


def load_accounts(raw: Path) -> pd.DataFrame:
    acc = pd.read_csv(raw / f"{PREFIX}_accounts.csv", dtype=str)
    acc.columns = ["bank_name", "bank_id", "account", "entity_id", "entity_name"]
    acc["bank_id"] = normalize_bank(acc["bank_id"])
    # "Corporation #33520" -> "Corporation"
    acc["entity_type"] = acc["entity_name"].str.replace(r"\s*#\d+$", "", regex=True)
    acc["id"] = node_id(acc["bank_id"], acc["account"])
    return acc


def load_patterns(raw: Path) -> pd.DataFrame:
    """Parse the BEGIN/END blocks of the patterns file into one row per
    transaction, tagged with pattern_id, pattern_type and the detail text."""
    rows, pid, ptype, detail = [], -1, None, None
    header = re.compile(r"BEGIN LAUNDERING ATTEMPT - ([A-Z\-]+):?\s*(.*)")
    with open(raw / f"{PREFIX}_Patterns.txt", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("END"):
                continue
            if line.startswith("BEGIN"):
                pid += 1
                ptype, detail = header.match(line).groups()
                continue
            rows.append([pid, ptype, detail.strip()] + line.split(","))
    pat = pd.DataFrame(rows, columns=["pattern_id", "pattern_type", "pattern_detail"] + TX_COLUMNS)
    pat["timestamp"] = pd.to_datetime(pat["timestamp"], format="%Y/%m/%d %H:%M")
    pat["from_bank"] = normalize_bank(pat["from_bank"])
    pat["to_bank"] = normalize_bank(pat["to_bank"])
    for col in ["amount_received", "amount_paid"]:
        pat[col] = pat[col].astype(float)
    pat["is_laundering"] = pat["is_laundering"].astype("int8")
    pat["src"] = node_id(pat["from_bank"], pat["from_account"])
    pat["dst"] = node_id(pat["to_bank"], pat["to_account"])
    # "Max 10 hops" / "Max 16-degree Fan-Out" -> 10 / 16
    pat["pattern_max_size"] = pat["pattern_detail"].str.extract(r"Max (\d+)")[0].astype("Int64")
    return pat


# --------------------------------------------------------------------------- #
# Cleaning / feature engineering
# --------------------------------------------------------------------------- #
def implied_usd_rates(tx: pd.DataFrame) -> pd.Series:
    """15 currencies appear. The dataset has no rate table, but 72k
    cross-currency transfers carry both sides of the conversion, so the
    median implied rate against USD is used (std is tiny, see the notebook)."""
    cross = tx[tx["receiving_currency"] != tx["payment_currency"]]
    pay_usd = cross[cross["payment_currency"] == "US Dollar"]
    rec_usd = cross[cross["receiving_currency"] == "US Dollar"]
    obs = pd.concat([
        pd.DataFrame({"currency": pay_usd["receiving_currency"].astype(str),
                      "usd_rate": pay_usd["amount_paid"] / pay_usd["amount_received"]}),
        pd.DataFrame({"currency": rec_usd["payment_currency"].astype(str),
                      "usd_rate": rec_usd["amount_received"] / rec_usd["amount_paid"]}),
    ])
    obs = obs.replace([np.inf, -np.inf], np.nan).dropna()
    rates = obs.groupby("currency")["usd_rate"].median()
    rates["US Dollar"] = 1.0
    missing = set(tx["payment_currency"].astype(str)) - set(rates.index)
    if missing:
        raise ValueError(f"No implied USD rate for currencies: {missing}")
    return rates.sort_index()


def build_edges(tx: pd.DataFrame, rates: pd.Series, patterns: pd.DataFrame):
    """Return (edges, self_loops, stats). One edge per transfer, amount in USD."""
    stats = {"raw_transactions": len(tx)}

    dup = tx.duplicated()
    stats["exact_duplicates_dropped"] = int(dup.sum())
    tx = tx[~dup].copy()

    tx["src"] = node_id(tx["from_bank"], tx["from_account"])
    tx["dst"] = node_id(tx["to_bank"], tx["to_account"])
    tx["amount"] = tx["amount_paid"] * tx["payment_currency"].astype(str).map(rates).astype(float)

    # Attach ground-truth pattern membership (every pattern row matches exactly one transfer)
    tx = tx.merge(
        patterns[TX_KEY + ["pattern_id", "pattern_type"]], on=TX_KEY, how="left",
        validate="many_to_one",
    )
    tx["pattern_id"] = tx["pattern_id"].astype("Int32")
    stats["pattern_transactions_matched"] = int(tx["pattern_id"].notna().sum())

    loop = tx["src"] == tx["dst"]
    stats["self_loops_removed"] = int(loop.sum())
    stats["self_loop_laundering"] = int(tx.loc[loop, "is_laundering"].sum())

    cols = ["src", "dst", "amount", "timestamp", "amount_paid", "payment_currency",
            "amount_received", "receiving_currency", "payment_format", "is_laundering",
            "pattern_id", "pattern_type"]
    edges = tx.loc[~loop, cols].sort_values("timestamp", kind="stable").reset_index(drop=True)
    self_loops = tx.loc[loop, cols].reset_index(drop=True)
    stats["edges"] = len(edges)
    stats["laundering_edges"] = int(edges["is_laundering"].sum())
    return edges, self_loops, stats


def aggregate_edges(edges: pd.DataFrame) -> pd.DataFrame:
    """Collapse parallel transfers between the same ordered pair. Much smaller
    graph for PageRank / LPA / motif search."""
    agg = edges.groupby(["src", "dst"], observed=True, sort=False).agg(
        tx_count=("amount", "size"),
        amount=("amount", "sum"),
        max_amount=("amount", "max"),
        first_ts=("timestamp", "min"),
        last_ts=("timestamp", "max"),
        laundering_count=("is_laundering", "sum"),
    ).reset_index()
    agg["is_laundering"] = (agg["laundering_count"] > 0).astype("int8")
    return agg


def build_vertices(accounts: pd.DataFrame, edges: pd.DataFrame) -> pd.DataFrame:
    """One vertex per account that sends or receives at least one non-self
    transfer. `balance` is not in the dataset: it is approximated by the net
    USD flow over the observation window (received - sent)."""
    out_f = edges.groupby("src", observed=True).agg(
        out_tx=("amount", "size"), total_sent=("amount", "sum"),
        out_laundering_tx=("is_laundering", "sum"))
    in_f = edges.groupby("dst", observed=True).agg(
        in_tx=("amount", "size"), total_received=("amount", "sum"),
        in_laundering_tx=("is_laundering", "sum"))
    flows = out_f.join(in_f, how="outer").fillna(0)
    flows.index.name = "id"

    pat_types = (
        pd.concat([edges[["src", "pattern_type"]].rename(columns={"src": "id"}),
                   edges[["dst", "pattern_type"]].rename(columns={"dst": "id"})])
        .dropna().drop_duplicates()
        .groupby("id")["pattern_type"].agg(lambda s: ",".join(sorted(s)))
        .rename("pattern_types")
    )

    acc = accounts.set_index("id")
    if not acc.index.is_unique:
        raise ValueError("bank_id + account is not unique in the accounts file")
    v = flows.join(acc[["entity_type", "bank_id", "bank_name", "entity_id", "entity_name"]], how="left")
    v = v.join(pat_types, how="left").reset_index()

    v = v.rename(columns={"entity_type": "account_type"})
    for c in ["out_tx", "in_tx", "out_laundering_tx", "in_laundering_tx"]:
        v[c] = v[c].astype("int64")
    v["balance"] = v["total_received"] - v["total_sent"]
    v["laundering_tx"] = v["out_laundering_tx"] + v["in_laundering_tx"]
    v["is_laundering_account"] = (v["laundering_tx"] > 0).astype("int8")
    return v[["id", "account_type", "balance", "total_received", "total_sent",
              "in_tx", "out_tx", "laundering_tx", "is_laundering_account", "pattern_types",
              "bank_id", "bank_name", "entity_id", "entity_name"]]


# --------------------------------------------------------------------------- #
# Output
# --------------------------------------------------------------------------- #
def to_spark_parquet(df: pd.DataFrame, path: Path) -> None:
    """Spark 3.x cannot read Parquet TIMESTAMP(NANOS); write microseconds and
    plain strings instead of pandas categoricals."""
    df = df.copy()
    for c in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[c]):
            df[c] = df[c].astype("datetime64[us]")
        elif isinstance(df[c].dtype, pd.CategoricalDtype):
            df[c] = df[c].astype(str)
    df.to_parquet(path, index=False, engine="pyarrow")


def run(raw: Path, out: Path) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    tx = load_transactions(raw)
    accounts = load_accounts(raw)
    patterns = load_patterns(raw)

    rates = implied_usd_rates(tx)
    edges, self_loops, stats = build_edges(tx, rates, patterns)
    edges_agg = aggregate_edges(edges)
    vertices = build_vertices(accounts, edges)

    # Referential integrity: every edge endpoint is a vertex with metadata
    vid = set(vertices["id"])
    assert edges["src"].isin(vid).all() and edges["dst"].isin(vid).all()
    assert vertices["account_type"].notna().all(), "edge endpoint missing from accounts file"

    to_spark_parquet(vertices, out / "vertices.parquet")
    to_spark_parquet(edges, out / "edges.parquet")
    to_spark_parquet(edges_agg, out / "edges_agg.parquet")
    to_spark_parquet(self_loops, out / "self_loops.parquet")
    to_spark_parquet(patterns, out / "patterns.parquet")
    rates.rename("usd_rate").to_csv(out / "exchange_rates.csv")

    stats.update({
        "accounts_in_file": len(accounts),
        "vertices": len(vertices),
        "accounts_without_transfers": len(accounts) - len(vertices),
        "aggregated_edges": len(edges_agg),
        "laundering_accounts": int(vertices["is_laundering_account"].sum()),
        "patterns": int(patterns["pattern_id"].nunique()),
        "pattern_transactions": len(patterns),
        "time_min": str(edges["timestamp"].min()),
        "time_max": str(edges["timestamp"].max()),
    })
    with open(out / "preprocess_summary.json", "w") as fh:
        json.dump(stats, fh, indent=2)
    return stats


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", type=Path, default=root / "data" / "raw")
    ap.add_argument("--out", type=Path, default=root / "data" / "processed")
    args = ap.parse_args()
    print(json.dumps(run(args.raw, args.out), indent=2))
