"""
Distributed graph analytics on the IBM AML "HI-Small" graph with Spark GraphFrames.

Implements Part B of the assignment on the tables written by preprocess.py:
    Task 1  Graph construction           vertices (id, account_type, balance), edges (src, dst, amount, timestamp)
    Task 2  Structural network metrics   in/out degree, degree distribution, PageRank top 10
    Task 3  Motif finding                3-node cycles A->B->C->A with every hop > 10,000 USD (+ 2-node extension)
    Task 4  Community detection          Connected Components, Strongly Connected Components (rings of any
                                         length), ring feeders, Label Propagation communities
Every result is checked against the ground truth in patterns.parquet.

Results go to results/ (CSV tables + summary.json); everything is also printed.

Usage (from the project root):
    python graph_analysis.py --tasks 1
    python graph_analysis.py --tasks 2,3 --threshold 10000

Setup: PySpark 4.2 + graphframes-py 0.12.3 and a compatible Java runtime.
The matching GraphFrames JVM package is resolved through Spark's package configuration.
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

ROOT = Path(__file__).resolve().parent
GF_PACKAGE = "io.graphframes:graphframes-spark4_2.13:0.12.3"
GF_REPOSITORY = "https://repos.spark-packages.org"


# --------------------------------------------------------------------------- #
# Spark session and result helpers
# --------------------------------------------------------------------------- #
def make_spark(memory, partitions):
    builder = (SparkSession.builder.master("local[*]").appName("aml-graphframes")
               .config("spark.driver.memory", memory)
               .config("spark.sql.shuffle.partitions", partitions)
               .config("spark.default.parallelism", partitions)
               .config("spark.ui.enabled", "false")
               .config("spark.ui.showConsoleProgress", "false")
               .config("spark.jars.packages", GF_PACKAGE)
               .config("spark.jars.repositories", GF_REPOSITORY))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class Results:
    """Collects key numbers into summary.json and writes result tables as CSV."""

    def __init__(self, out: Path):
        self.out = out
        out.mkdir(parents=True, exist_ok=True)
        self.summary = {}

    def put(self, task, key, value):
        self.summary.setdefault(task, {})[key] = value
        print(f"  {key}: {value}")

    def table(self, name, df: DataFrame, title=None, show=20):
        pdf = df.toPandas()
        pdf.to_csv(self.out / f"{name}.csv", index=False)
        if title:
            print(f"\n  {title}  ->  results/{name}.csv")
        if show:
            print(pdf.head(show).to_string(index=False, max_colwidth=60))
        return pdf

    def save(self):
        with open(self.out / "summary.json", "w") as fh:
            json.dump(self.summary, fh, indent=2, default=str)


def section(title):
    print("\n" + "=" * 100 + f"\n{title}\n" + "=" * 100)


def ratio(a, b):
    return round(a / b, 4) if b else None


# --------------------------------------------------------------------------- #
# Task 1: graph construction
# --------------------------------------------------------------------------- #
def task1_build(spark, data: Path, R: Results):
    from graphframes import GraphFrame
    section("Task 1 - Graph construction")

    vertices = spark.read.parquet((data / "vertices.parquet").as_posix()).cache()
    edges = spark.read.parquet((data / "edges.parquet").as_posix()).cache()
    edges_agg = spark.read.parquet((data / "edges_agg.parquet").as_posix()).cache()
    patterns = spark.read.parquet((data / "patterns.parquet").as_posix()).cache()

    required_columns = {
        "vertices": (vertices, {"id", "account_type", "balance", "is_laundering_account", "in_tx", "out_tx"}),
        "edges": (edges, {"src", "dst", "amount", "timestamp", "is_laundering"}),
        "edges_agg": (edges_agg, {"src", "dst", "tx_count", "amount", "is_laundering"}),
        "patterns": (patterns, {"pattern_id", "pattern_type", "src", "dst"}),
    }
    for table_name, (table, required) in required_columns.items():
        missing = required.difference(table.columns)
        if missing:
            raise ValueError(f"{table_name}.parquet is missing columns: {', '.join(sorted(missing))}")

    vertex_id_type = vertices.schema["id"].dataType
    for table_name, table in (("edges", edges), ("edges_agg", edges_agg)):
        for endpoint in ("src", "dst"):
            if table.schema[endpoint].dataType != vertex_id_type:
                raise TypeError(f"{table_name}.{endpoint} type must match vertices.id")

    g = GraphFrame(vertices, edges)            # one edge per transfer: motifs need per-transfer amount & time
    g_agg = GraphFrame(vertices, edges_agg)    # one edge per account pair: PageRank / CC / LPA

    nv, ne, na = vertices.count(), edges.count(), edges_agg.count()
    R.put("task1", "vertices", nv)
    R.put("task1", "edges (transfers)", ne)
    R.put("task1", "edges_agg (account pairs)", na)
    R.put("task1", "pattern transactions", patterns.count())
    vertex_schema = [f"{field.name}:{field.dataType.simpleString()}" for field in vertices.schema.fields]
    edge_schema = [f"{field.name}:{field.dataType.simpleString()}" for field in edges.schema.fields]
    aggregate_schema = [f"{field.name}:{field.dataType.simpleString()}" for field in edges_agg.schema.fields]
    R.put("task1", "vertices schema", vertex_schema)
    R.put("task1", "edges schema (one row per transfer; amount in USD)", edge_schema)
    R.put("task1", "edges_agg schema (one row per directed account pair)", aggregate_schema)
    R.put("task1", "amount unit", "USD, converted using daily currency rates")
    R.put("task1", "balance meaning", "derived net USD flow (total_received - total_sent), not a source balance")

    # Consistency with the preprocessing run and referential integrity
    expected = json.loads((data / "preprocess_summary.json").read_text())
    handoff_fields = {
        "raw_transactions": "raw transactions",
        "exact_duplicates_dropped": "exact duplicates dropped",
        "self_loops_removed": "self-loops stored separately, excluded from graph",
        "self_loop_laundering": "laundering self-loops stored separately",
        "laundering_transactions": "laundering transactions before self-loop exclusion",
        "laundering_edges": "laundering transactions retained in graph edges",
        "pattern_transactions_matched": "pattern transactions matched before self-loop exclusion",
        "pattern_transactions_in_graph": "pattern transactions retained in graph edges",
        "pattern_transactions_in_self_loops": "pattern transactions stored in self-loops",
    }
    for field, label in handoff_fields.items():
        if field in expected:
            R.put("task1", label, expected[field])
    expected_counts = (expected["vertices"], expected["edges"], expected["aggregated_edges"])
    if (nv, ne, na) != expected_counts:
        raise ValueError(
            "row counts differ from preprocess_summary.json; "
            "re-run `python preprocess.py` before Task 1"
        )
    vertex_ids = vertices.select("id")
    dangling = sum(
        edges_to_check.select(F.col(endpoint).alias("endpoint"))
        .join(vertex_ids.select(F.col("id").alias("endpoint")), "endpoint", "left_anti")
        .limit(1).count()
        for edges_to_check in (edges, edges_agg)
        for endpoint in ("src", "dst")
    )
    if dangling:
        raise ValueError(f"{dangling} endpoint checks found edges pointing to unknown vertices")
    R.put("task1", "integrity check", "passed (counts match preprocess_summary.json, no dangling edges)")
    R.put("task1", "GraphFrame per transfer", "created")
    R.put("task1", "GraphFrame per account pair", "created")

    base = vertices.agg(F.avg("is_laundering_account")).first()[0]
    R.put("task1", "base rate of laundering accounts", round(base, 4))
    return vertices, edges, edges_agg, patterns, g, g_agg, base


# --------------------------------------------------------------------------- #
# Task 2: structural network metrics
# --------------------------------------------------------------------------- #
def task2_metrics(g, g_agg, vertices, base, R: Results, top, hub_threshold):
    section("Task 2 - Structural network metrics")

    deg = (vertices.select("id", "account_type", "bank_name", "is_laundering_account", "laundering_tx")
           .join(g.inDegrees, "id", "left").join(g.outDegrees, "id", "left")
           .join(g_agg.inDegrees.withColumnRenamed("inDegree", "inCounterparties"), "id", "left")
           .join(g_agg.outDegrees.withColumnRenamed("outDegree", "outCounterparties"), "id", "left")
           .fillna(0, subset=["inDegree", "outDegree", "inCounterparties", "outCounterparties"])
           .withColumn("degree", F.col("inDegree") + F.col("outDegree"))
           .cache())

    # Basic statistics of the four degree measures
    cols = ["inDegree", "outDegree", "inCounterparties", "outCounterparties"]
    stats = deg.select(*[F.struct(F.lit(c).alias("measure"), F.min(c).alias("min"),
                                  F.expr(f"percentile_approx({c}, 0.5)").alias("median"),
                                  F.round(F.avg(c), 2).alias("mean"),
                                  F.expr(f"percentile_approx({c}, 0.99)").alias("p99"),
                                  F.max(c).alias("max")).alias(c) for c in cols])
    stats = stats.select(F.explode(F.array(*cols)).alias("s")).select("s.*")
    R.table("task2_degree_stats", stats, "Degree statistics (inDegree/outDegree = transfers, *Counterparties = distinct accounts)")

    # Degree distribution in powers of two: bucket k holds degrees in [2^k, 2^(k+1))
    def buckets(col):
        return (deg.withColumn("bucket", F.when(F.col(col) == 0, F.lit(-1)).otherwise(F.floor(F.log2(F.col(col)))))
                .groupBy("bucket").agg(F.count("*").alias(f"{col}_accounts")))
    dist = (buckets("inDegree").join(buckets("outDegree"), "bucket", "outer").fillna(0).orderBy("bucket")
            .withColumn("degree_range", F.when(F.col("bucket") == -1, F.lit("0"))
                        .otherwise(F.concat(F.pow(2, F.col("bucket")).cast("long").cast("string"), F.lit("-"),
                                            (F.pow(2, F.col("bucket") + 1) - 1).cast("long").cast("string"))))
            .select("degree_range", "inDegree_accounts", "outDegree_accounts"))
    R.table("task2_degree_distribution", dist, "Degree distribution (number of accounts per degree range)")

    R.table("task2_top_out_degree", deg.orderBy(F.desc("outDegree")).limit(top)
            .select("id", "account_type", "bank_name", "outDegree", "outCounterparties", "inDegree"),
            f"Top {top} accounts by out-degree")
    R.table("task2_top_in_degree", deg.orderBy(F.desc("inDegree")).limit(top)
            .select("id", "account_type", "bank_name", "inDegree", "inCounterparties", "outDegree"),
            f"Top {top} accounts by in-degree")
    hubs = deg.filter(F.col("outDegree") > hub_threshold)
    R.put("task2", f"hub accounts (outDegree > {hub_threshold})", hubs.count())
    R.put("task2", "share of all transfers sent by hubs",
          ratio(hubs.agg(F.sum("outDegree")).first()[0] or 0, deg.agg(F.sum("outDegree")).first()[0]))

    # PageRank on the account-pair graph (one link per counterparty)
    pr = g_agg.pageRank(resetProbability=0.15, maxIter=10).vertices.select("id", "pagerank")
    ranked = (pr.join(deg, "id")
              .withColumn("laundering_share_of_tx", F.round(F.col("laundering_tx") / F.col("degree"), 4))
              .orderBy(F.desc("pagerank")).cache())
    R.table("task2_pagerank_top", ranked.limit(top).select(
        "id", F.round("pagerank", 2).alias("pagerank"), "account_type", "bank_name", "inDegree", "inCounterparties",
        "outDegree", "is_laundering_account", "laundering_share_of_tx"),
        f"Top {top} most influential accounts by PageRank (resetProbability=0.15, maxIter=10)")
    for k in (10, 100):
        rate = ranked.limit(k).agg(F.avg("is_laundering_account")).first()[0]
        R.put("task2", f"laundering-account rate in PageRank top {k}", f"{rate:.2%} ({rate / base:.1f}x base rate)")
    return deg


# --------------------------------------------------------------------------- #
# Task 3: motif finding
# --------------------------------------------------------------------------- #
def canonical_cycle(a, b, c):
    """Rotate a directed 3-cycle so that it starts at its smallest account id
    (A->B->C, B->C->A and C->A->B are the same ring)."""
    return (F.when((a < b) & (a < c), F.array(a, b, c))
            .when((b < a) & (b < c), F.array(b, c, a))
            .otherwise(F.array(c, a, b)))


def task3_motifs(vertices, edges, R: Results, threshold):
    from graphframes import GraphFrame
    section(f"Task 3 - Motif finding (cyclic transfers, every hop > {threshold:,.0f} USD)")

    big = edges.filter(F.col("amount") > threshold).cache()
    g_big = GraphFrame(vertices, big)            # filter first: keeps the motif joins small
    R.put("task3", f"transfers > {threshold:,.0f} USD", big.count())

    # The assignment's query
    motifs = (g_big.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
              .filter(f"e1.amount > {threshold} AND e2.amount > {threshold} AND e3.amount > {threshold}"))
    m = motifs.select(
        F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"),
        (F.col("e1.is_laundering") * F.col("e2.is_laundering") * F.col("e3.is_laundering")).alias("all_laundering"),
        ((F.col("e1.timestamp") <= F.col("e2.timestamp")) & (F.col("e2.timestamp") <= F.col("e3.timestamp"))).alias("in_time_order"),
        (F.col("e1.amount") + F.col("e2.amount") + F.col("e3.amount")).alias("cycle_usd"),
    ).withColumn("cycle", canonical_cycle(F.col("a"), F.col("b"), F.col("c"))).cache()
    R.put("task3", "motif rows returned by find() (rotations x parallel transfers)", m.count())

    cycles = (m.groupBy("cycle").agg(
        F.count("*").alias("motif_rows"),
        F.max("all_laundering").alias("fully_laundering"),
        F.max(F.col("in_time_order").cast("int")).alias("time_ordered"),
        F.max((F.col("in_time_order").cast("int") * F.col("all_laundering"))).alias("time_ordered_laundering"),
        F.round(F.max("cycle_usd"), 2).alias("max_cycle_usd"))
        .withColumn("A", F.col("cycle")[0]).withColumn("B", F.col("cycle")[1]).withColumn("C", F.col("cycle")[2])
        .cache())
    acct = vertices.select("id", "account_type")
    for x in ("A", "B", "C"):
        cycles = cycles.join(acct.withColumnRenamed("id", x).withColumnRenamed("account_type", f"type_{x}"), x, "left")
    n_cyc = cycles.count()
    n_laund = cycles.filter("fully_laundering = 1").count()
    R.put("task3", "distinct 3-cycles", n_cyc)
    R.put("task3", "3-cycles where every hop is laundering", f"{n_laund} ({ratio(n_laund, n_cyc):.1%})")
    R.put("task3", "3-cycles with a time-ordered path A->B->C->A", cycles.filter("time_ordered = 1").count())
    R.table("task3_cycles", cycles.orderBy(F.desc("fully_laundering"), F.desc("max_cycle_usd")).select(
        "A", "B", "C", "type_A", "type_B", "type_C", "motif_rows", "fully_laundering", "time_ordered", "max_cycle_usd"),
        "Distinct 3-cycles (one row per ring, rotations merged)")

    # Ground truth: documented CYCLE attempts with exactly 3 hops
    cyc_gt = (edges.filter("pattern_type = 'CYCLE'").groupBy("pattern_id").agg(
        F.count("*").alias("hops"), F.min("amount").alias("min_hop_usd"),
        F.array_sort(F.array_distinct(F.flatten(F.collect_list(F.array("src", "dst"))))).alias("accounts")))
    three_hop = cyc_gt.filter("hops = 3 AND size(accounts) = 3")
    reachable = three_hop.filter(F.col("min_hop_usd") > threshold)
    found = three_hop.join(cycles.select(F.array_sort("cycle").alias("accounts")).distinct(), "accounts")
    R.put("task3", "documented CYCLE attempts (all lengths)", cyc_gt.count())
    R.put("task3", "documented 3-hop cycles / with every hop over threshold / found by the motif",
          f"{three_hop.count()} / {reachable.count()} / {found.count()}")

    # Extension: 2-node cycles A->B->A (the most common documented cycle length)
    two = (g_big.find("(a)-[e1]->(b); (b)-[e2]->(a)").filter("a.id < b.id")
           .groupBy(F.col("a.id").alias("A"), F.col("b.id").alias("B"))
           .agg(F.max(F.col("e1.is_laundering") * F.col("e2.is_laundering")).alias("fully_laundering")).cache())
    n_two, n_two_l = two.count(), two.filter("fully_laundering = 1").count()
    two_gt = cyc_gt.filter("hops = 2 AND size(accounts) = 2")
    two_found = two_gt.join(two.select(F.array_sort(F.array("A", "B")).alias("accounts")), "accounts")
    R.put("task3", "extension - distinct 2-cycles A->B->A", n_two)
    R.put("task3", "extension - 2-cycles where both hops are laundering", f"{n_two_l} ({ratio(n_two_l, n_two):.1%})")
    R.put("task3", "extension - documented 2-hop cycles / found", f"{two_gt.count()} / {two_found.count()}")
    return big, g_big


# --------------------------------------------------------------------------- #
# Task 4: community detection and connected components
# --------------------------------------------------------------------------- #
def pattern_recovery(patterns, assignment: DataFrame, group_col, eligible: DataFrame):
    """For each documented attempt: are all its accounts (that are vertices) in ONE group, and is
    that group eligible (e.g. a ring, or a small community)? Returns recovery counts per typology."""
    accounts = (patterns.select("pattern_id", "pattern_type", F.explode(F.array("src", "dst")).alias("id")).distinct()
                .join(assignment.select("id", group_col), "id"))
    per_attempt = (accounts.groupBy("pattern_type", "pattern_id")
                   .agg(F.countDistinct(group_col).alias("groups"), F.first(group_col).alias(group_col))
                   .join(eligible.select(group_col).withColumn("eligible", F.lit(1)), group_col, "left")
                   .withColumn("recovered", ((F.col("groups") == 1) & F.col("eligible").isNotNull()).cast("int")))
    return (per_attempt.groupBy("pattern_type").agg(F.count("*").alias("attempts"), F.sum("recovered").alias("recovered"))
            .withColumn("recovered_pct", F.round(100 * F.col("recovered") / F.col("attempts"), 1))
            .orderBy(F.desc("recovered_pct")))


def task4_communities(vertices, edges_agg, big, g_big, g_agg, patterns, base, R: Results,
                      scc_iter, lpa_iter, hub_threshold, max_community):
    from graphframes import GraphFrame
    section("Task 4 - Community detection & connected components")

    # 4a. Weakly connected components on the whole graph (direction ignored)
    print("\n  4a. Connected Components (whole graph)")
    cc = g_agg.connectedComponents(algorithm="graphx")
    cc_sizes = cc.groupBy("component").agg(F.count("*").alias("accounts"),
                                           F.sum("is_laundering_account").alias("laundering_accounts")).cache()
    giant = cc_sizes.orderBy(F.desc("accounts")).first()
    total_laund = vertices.agg(F.sum("is_laundering_account")).first()[0]
    R.put("task4", "connected components", cc_sizes.count())
    R.put("task4", "giant component: accounts / share", f"{giant['accounts']} / {ratio(giant['accounts'], vertices.count()):.1%}")
    R.put("task4", "laundering accounts inside the giant component",
          f"{giant['laundering_accounts']} of {total_laund} ({ratio(giant['laundering_accounts'], total_laund):.1%})")

    # 4b. Strongly connected components on the > threshold graph: every directed cycle of any
    #     length lies inside one SCC, so SCCs of size >= 2 are the money-laundering rings.
    print("\n  4b. Strongly Connected Components (transfers above the motif threshold) = rings of any length")
    scc = g_big.stronglyConnectedComponents(maxIter=scc_iter).select("id", "component", "account_type", "is_laundering_account")
    ring_sizes = (scc.groupBy("component").agg(F.count("*").alias("accounts"),
                                                F.sum("is_laundering_account").alias("laundering_accounts"))
                  .filter("accounts > 1").cache())
    members = scc.join(ring_sizes.select("component"), "component").cache()
    inside = (big.join(members.select(F.col("id").alias("src"), F.col("component").alias("c_src")), "src")
              .join(members.select(F.col("id").alias("dst"), F.col("component").alias("c_dst")), "dst")
              .filter("c_src = c_dst"))
    ring_stats = inside.groupBy(F.col("c_src").alias("component")).agg(
        F.count("*").alias("transfers"), F.sum("is_laundering").alias("laundering_transfers"),
        F.round(F.sum("amount"), 0).alias("total_usd"),
        F.concat_ws(", ", F.array_sort(F.collect_set("pattern_type"))).alias("pattern_types"))
    rings = ring_sizes.join(ring_stats, "component", "left").orderBy(F.desc("accounts"), F.desc("transfers")).cache()
    n_rings, ring_acc = rings.count(), members.count()
    ring_laund = members.agg(F.avg("is_laundering_account")).first()[0]
    tr = rings.agg(F.sum("transfers"), F.sum("laundering_transfers")).first()
    R.put("task4", "rings (SCCs with >= 2 accounts)", n_rings)
    R.put("task4", "accounts in rings / largest ring", f"{ring_acc} / {rings.agg(F.max('accounts')).first()[0]}")
    R.put("task4", "laundering-account rate in rings", f"{ring_laund:.1%} ({ring_laund / base:.0f}x base rate)")
    R.put("task4", "laundering share of transfers inside rings", f"{tr[1]} of {tr[0]} ({ratio(tr[1], tr[0]):.1%})")
    R.put("task4", "rings made only of laundering accounts",
          rings.filter("laundering_accounts = accounts").count())
    R.table("task4_scc_rings", rings, "Rings found by SCC (largest first)", show=15)
    rec = pattern_recovery(patterns, scc, "component", ring_sizes)
    R.table("task4_scc_pattern_recovery", rec, "Documented attempts whose accounts all sit in one ring")
    cyc = rec.filter("pattern_type = 'CYCLE'").first()
    R.put("task4", "documented CYCLE attempts recovered by SCC", f"{cyc['recovered']} of {cyc['attempts']}")

    # 4c. Feeders and exits: accounts outside a ring that send money into it / receive money from it
    print("\n  4c. Ring feeders and exits")
    m_comp = members.select("id", "component")
    into = (big.join(m_comp.withColumnRenamed("id", "dst"), "dst")
            .join(m_comp.withColumnRenamed("id", "src").withColumnRenamed("component", "src_component"), "src", "left")
            .filter(F.col("src_component").isNull() | (F.col("src_component") != F.col("component"))))
    out_of = (big.join(m_comp.withColumnRenamed("id", "src"), "src")
              .join(m_comp.withColumnRenamed("id", "dst").withColumnRenamed("component", "dst_component"), "dst", "left")
              .filter(F.col("dst_component").isNull() | (F.col("dst_component") != F.col("component"))))
    feeders = (into.groupBy("src").agg(F.countDistinct("component").alias("rings_fed"), F.count("*").alias("transfers"),
                                        F.sum("is_laundering").alias("laundering_transfers"),
                                        F.round(F.sum("amount"), 0).alias("total_usd"))
               .join(vertices.select(F.col("id").alias("src"), "account_type", "is_laundering_account"), "src")
               .orderBy(F.desc("laundering_transfers"), F.desc("transfers")))
    fi = into.agg(F.count("*"), F.sum("is_laundering")).first()
    fo = out_of.agg(F.count("*"), F.sum("is_laundering")).first()
    R.put("task4", "feeder accounts (send into a ring)", feeders.count())
    R.put("task4", "transfers into rings / laundering", f"{fi[0]} / {fi[1]} ({ratio(fi[1], fi[0]):.1%})")
    R.put("task4", "transfers out of rings / laundering", f"{fo[0]} / {fo[1]} ({ratio(fo[1], fo[0]):.1%})")
    R.table("task4_ring_feeders", feeders, "Feeder accounts", show=10)

    # 4d. Label Propagation on the account-pair graph, hubs removed so their labels do not flood the graph
    print(f"\n  4d. Label Propagation (maxIter={lpa_iter}, hubs with > {hub_threshold} outgoing transfers removed)")
    hubs = vertices.filter(F.col("out_tx") > hub_threshold).select("id")
    v_lpa = vertices.join(hubs, "id", "left_anti")
    e_lpa = (edges_agg.join(hubs.withColumnRenamed("id", "src"), "src", "left_anti")
             .join(hubs.withColumnRenamed("id", "dst"), "dst", "left_anti"))
    lpa = GraphFrame(v_lpa, e_lpa).labelPropagation(maxIter=lpa_iter).select("id", "label", "is_laundering_account").cache()
    comm = (lpa.groupBy("label").agg(F.count("*").alias("accounts"), F.sum("is_laundering_account").alias("laundering_accounts"))
            .withColumn("laundering_rate", F.round(F.col("laundering_accounts") / F.col("accounts"), 4))
            .withColumn("enrichment", F.round(F.col("laundering_rate") / F.lit(base), 1)).cache())
    R.put("task4", "hub accounts removed before LPA", hubs.count())
    R.put("task4", "LPA communities (incl. single accounts) / with >= 3 accounts",
          f"{comm.count()} / {comm.filter('accounts >= 3').count()}")
    R.put("task4", "largest LPA community", comm.agg(F.max("accounts")).first()[0])

    suspicious = comm.filter((F.col("accounts") >= 3) & (F.col("accounts") <= max_community)
                             & (F.col("laundering_rate") >= 0.5)).orderBy(F.desc("laundering_accounts"), F.desc("laundering_rate")).cache()
    s_acc = suspicious.agg(F.sum("accounts"), F.sum("laundering_accounts")).first()
    R.put("task4", f"suspicious communities (3-{max_community} accounts, >= 50% laundering accounts)", suspicious.count())
    R.put("task4", "accounts / laundering accounts in suspicious communities",
          f"{s_acc[0]} / {s_acc[1]} ({ratio(s_acc[1] or 0, total_laund):.1%} of all laundering accounts)")
    R.table("task4_lpa_suspicious_communities", suspicious, "Suspicious isolated communities (LPA)", show=15)

    small = comm.filter((F.col("accounts") >= 2) & (F.col("accounts") <= max_community))
    rec_lpa = pattern_recovery(patterns, lpa, "label", small)
    R.table("task4_lpa_pattern_recovery", rec_lpa, f"Documented attempts whose accounts all sit in one LPA community of 2-{max_community} accounts")

    # Do the SCC rings sit inside one LPA community?
    ring_in_lpa = (members.join(lpa.select("id", "label"), "id")
                   .groupBy("component").agg(F.countDistinct("label").alias("labels"), F.first("label").alias("label"))
                   .filter("labels = 1").join(suspicious.select("label"), "label", "left_semi"))
    R.put("task4", "SCC rings that fall entirely inside one suspicious LPA community", f"{ring_in_lpa.count()} of {n_rings}")


# --------------------------------------------------------------------------- #
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", type=Path, default=ROOT / "data" / "processed", help="output folder of preprocess.py")
    ap.add_argument("--out", type=Path, default=ROOT / "results", help="where CSV tables and summary.json are written")
    ap.add_argument("--tasks", default="1", help="comma-separated task selection (Task 1 always runs; default: 1)")
    ap.add_argument("--threshold", type=float, default=10_000, help="USD threshold of the motif / SCC graph")
    ap.add_argument("--top", type=int, default=10, help="size of the top-k tables")
    ap.add_argument("--hub-threshold", type=int, default=1000, help="out-degree above which an account counts as a hub")
    ap.add_argument("--scc-iter", type=int, default=10)
    ap.add_argument("--lpa-iter", type=int, default=5)
    ap.add_argument("--max-community", type=int, default=50, help="largest LPA community size considered a candidate ring")
    ap.add_argument("--memory", default="8g", help="Spark driver memory")
    ap.add_argument("--partitions", type=int, default=32, help="shuffle partitions")
    args = ap.parse_args()
    tasks = {int(t.strip()) for t in args.tasks.split(",") if t.strip()}
    if not tasks.issubset({1, 2, 3, 4}):
        ap.error("--tasks may contain only 1, 2, 3, and 4")
    if args.top < 1 or args.threshold < 0 or args.partitions < 1:
        ap.error("--top and --partitions must be positive; --threshold cannot be negative")
    sys.stdout.reconfigure(line_buffering=True)          # show progress immediately when output is redirected

    t0 = time.time()
    spark = make_spark(args.memory, args.partitions)
    R = Results(args.out)
    spark.sparkContext.setCheckpointDir((args.out / "_checkpoints").resolve().as_uri())
    R.put("run", "spark / java", f"{spark.version} / {spark.sparkContext._jvm.System.getProperty('java.version')}")
    try:
        vertices, edges, edges_agg, patterns, g, g_agg, base = task1_build(spark, args.data, R)
        if 2 in tasks:
            t = time.time(); task2_metrics(g, g_agg, vertices, base, R, args.top, args.hub_threshold)
            R.put("run", "task 2 seconds", round(time.time() - t))
        big = g_big = None
        if 3 in tasks or 4 in tasks:
            t = time.time(); big, g_big = task3_motifs(vertices, edges, R, args.threshold)
            R.put("run", "task 3 seconds", round(time.time() - t))
        if 4 in tasks:
            t = time.time()
            task4_communities(vertices, edges_agg, big, g_big, g_agg, patterns, base, R,
                              args.scc_iter, args.lpa_iter, args.hub_threshold, args.max_community)
            R.put("run", "task 4 seconds", round(time.time() - t))
        R.put("run", "total seconds", round(time.time() - t0))
    finally:
        R.save()
        spark.stop()
    print(f"\nTask 1 completed. Results: {args.out}")


if __name__ == "__main__":
    main()
