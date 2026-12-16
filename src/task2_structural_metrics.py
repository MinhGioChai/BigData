from __future__ import annotations

import argparse
import csv
import json
import os
import time
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F


ROOT = Path(__file__).resolve().parents[1]
GF_PACKAGE = os.environ.get(
    "GRAPHFRAMES_PACKAGE", "io.graphframes:graphframes-spark4_2.13:0.12.3"
)
REQUIRED = {"vertices.parquet": {"id"}, "edges.parquet": {"src", "dst"}}


def make_spark(memory: str, partitions: int, workers: int) -> SparkSession:
    spark = (
        SparkSession.builder.master(f"local[{workers}]")
        .appName("aml-task2-graphframes")
        .config("spark.driver.memory", memory)
        .config("spark.driver.memoryOverhead", "2g")
        .config("spark.sql.shuffle.partitions", partitions)
        .config("spark.default.parallelism", partitions)
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.packages", GF_PACKAGE)
        .config("spark.jars.repositories", "https://repos.spark-packages.org")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_and_validate(spark: SparkSession, data_dir: Path):
    """Read the two inputs and ensure every edge endpoint is a vertex."""
    tables = {}
    for name, columns in REQUIRED.items():
        path = data_dir / name
        if not path.exists():
            raise FileNotFoundError(f"Missing {path}")
        table = spark.read.parquet(str(path))
        missing = columns.difference(table.columns)
        if missing:
            raise ValueError(f"{name} is missing: {', '.join(sorted(missing))}")
        tables[name] = table

    vertices = tables["vertices.parquet"].select("id").cache()
    # This is an in-memory projection only. It does not rewrite, aggregate, or
    # deduplicate edges.parquet, so repeated transactions remain parallel edges.
    # Disk cache keeps the 4.5M-edge input out of the JVM heap. It is reused
    # by the three PageRank runs without modifying the input Parquet file.
    edges = tables["edges.parquet"].select("src", "dst").persist(StorageLevel.DISK_ONLY)
    for endpoint in ("src", "dst"):
        unknown = (
            edges.select(F.col(endpoint).alias("id"))
            .join(vertices, "id", "left_anti")
            .limit(1)
            .count()
        )
        if unknown:
            raise ValueError(f"edges.{endpoint} contains an unknown vertex")

    vertices.count()
    edges.count()
    return vertices, edges


def write_rows(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def collect_rows(df) -> list[dict]:
    return [row.asDict(recursive=True) for row in df.collect()]


def degree_tables(graph, vertices):
    """Build one degree table with GraphFrame's in/out degree APIs."""
    in_degrees = graph.inDegrees.withColumnRenamed("inDegree", "in_degree")
    out_degrees = graph.outDegrees.withColumnRenamed("outDegree", "out_degree")
    degrees = (
        vertices.join(in_degrees, "id", "left")
        .join(out_degrees, "id", "left")
        .fillna(0, subset=["in_degree", "out_degree"])
        .withColumn("degree", F.col("in_degree") + F.col("out_degree"))
        .cache()
    )
    degrees.count()

    stats = []
    for measure in ("in_degree", "out_degree", "degree"):
        row = degrees.agg(
            F.min(measure).alias("min"),
            F.expr(f"percentile_approx({measure}, 0.5)").alias("median"),
            F.round(F.avg(measure), 2).alias("mean"),
            F.expr(f"percentile_approx({measure}, 0.99)").alias("p99"),
            F.max(measure).alias("max"),
        ).first()
        stats.append({"measure": measure, **row.asDict()})

    distribution = (
        degrees.select(
            F.when(F.col("degree") == 0, -1)
            .otherwise(F.floor(F.log2("degree")))
            .alias("bucket")
        )
        .groupBy("bucket")
        .count()
        .orderBy("bucket")
    )
    return (
        degrees,
        stats,
        distribution,
        degrees.orderBy(F.desc("in_degree"), "id").limit(10),
        degrees.orderBy(F.desc("out_degree"), "id").limit(10),
    )


def pagerank_rows(graph, vertices: int, edges: int, iterations: list[int]) -> list[dict]:
    rows = []
    for max_iter in iterations:
        started = time.perf_counter()
        ranks = graph.pageRank(resetProbability=0.15, maxIter=max_iter).vertices
        top = ranks.select("id", "pagerank").orderBy(F.desc("pagerank"), "id").limit(10).collect()
        seconds = round(time.perf_counter() - started, 3)
        for rank, row in enumerate(top, start=1):
            rows.append({
                "max_iter": max_iter,
                "rank": rank,
                "id": row["id"],
                "pagerank": row["pagerank"],
                "vertices": vertices,
                "edges": edges,
                "pagerank_seconds": seconds,
            })
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=ROOT / "data" / "processed")
    parser.add_argument("--out", type=Path, default=ROOT / "results" / "task2")
    parser.add_argument("--iterations", default="5,10,20")
    parser.add_argument("--memory", default="8g")
    parser.add_argument("--partitions", type=int, default=64)
    parser.add_argument("--workers", type=int, default=4,
                        help="local Spark workers; fewer workers reduce concurrent heap use")
    args = parser.parse_args()
    iterations = [int(value) for value in args.iterations.split(",")]
    if not iterations or any(value < 1 for value in iterations):
        parser.error("--iterations must contain positive integers, for example 5,10,20")

    started = time.perf_counter()
    spark = make_spark(args.memory, args.partitions, args.workers)
    try:
        from graphframes import GraphFrame

        vertices, edges = read_and_validate(spark, args.data)
        graph = GraphFrame(vertices, edges)
        degrees, stats, distribution, top_in, top_out = degree_tables(graph, vertices)
        vertex_count = vertices.count()
        edge_count = edges.count()
        ranks = pagerank_rows(graph, vertex_count, edge_count, iterations)

        write_rows(args.out / "degree_stats.csv", stats)
        write_rows(args.out / "degree_distribution.csv", collect_rows(distribution))
        write_rows(args.out / "top_in_degree.csv", collect_rows(top_in))
        write_rows(args.out / "top_out_degree.csv", collect_rows(top_out))
        write_rows(args.out / "pagerank_top10.csv", ranks)
        write_rows(
            args.out / "pagerank_runs.csv",
            [
                {key: row[key] for key in ("max_iter", "vertices", "edges", "pagerank_seconds")}
                for row in ranks if row["rank"] == 1
            ],
        )
        (args.out / "summary.json").write_text(
            json.dumps({
                "iterations": iterations,
                "reset_probability": 0.15,
                "graph": "edges.parquet",
                "pagerank_top10": "pagerank_top10.csv",
                "total_wall_seconds": round(time.perf_counter() - started, 3),
            }, indent=2),
            encoding="utf-8",
        )
        print(f"Task 2 results written to {args.out}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
