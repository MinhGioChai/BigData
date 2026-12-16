# GraphFrames official research for the general Scala comparison

Reviewed **2026-10-26**. Comparison baseline **GraphFrames v0.12.3**; project Spark 4.2.0. This is API/source research, not new benchmark evidence. User clarified: **Scala code for both frameworks in .ipynb**, Python only as an API-availability note.

## Important conclusions to retain

1. GraphFrames has Scala and Python APIs; GraphX lacks corresponding Python API. A Python/Jupyter notebook container does not require Python algorithm code. Set notebook language/kernel metadata to Scala if code cells are Scala.
2. GraphFrames represents vertices and edges as DataFrames with `id`, `src`, `dst`; accepts String IDs as well as integral IDs. When a GraphX-backed algorithm needs numeric IDs, conversion can index String IDs internally. A shared explicit mapping is useful for a fair comparison, but is not an intrinsic requirement of every GraphFrames API.
3. GraphFrames **has `pregel` and `aggregateMessages`**. Both are native DataFrame APIs; do not present Pregel as GraphX-only.
4. v0.12.3 **has PageRank, parallel personalized PageRank, SCC and SVD++ APIs**. They wrap bundled GraphX. A docs quick-start table saying “No” for native support must not be interpreted as “no public API”.
5. GF v0.12.3 **has `triplets`**, `asReversed()` and `asUndirected()`. It has no specifically named GraphX-style `mapTriplets`, `groupEdges`, `mask`, or GraphX `PartitionStrategy` API; equivalent operations can be composed from DataFrame transformations, with their semantics stated.
6. Many newer convenience methods already exist at this exact tag: `kCore`, `detectingCycles`, `maximalIndependentSet`, `hyperANF`, `allPaths`, `randomWalksBasedEmbedding`, `aggregateNeighbors`, typed-degree methods. Do not use a GraphFrames 0.8-era capability matrix.
7. `g.toGraphX` in v0.12.3 returns `org.apache.spark.graphframes.graphx.Graph[Row,Row]`, the **bundled fork**, not `org.apache.spark.graphx.Graph[Row,Row]` from native Spark. The official conversion webpage contains an old import example. Prefer pinned source for this type detail.

## Primary sources and specific claims

### Graph representation and direct methods

- Public class and methods, exact v0.12.3: https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/GraphFrame.scala
- Creating graphs: https://graphframes.io/04-user-guide/01-creating-graphframes.html
- Basic transformations: https://graphframes.io/04-user-guide/02-basic-operations.html
- Conversion guide (API namespace caution above): https://graphframes.io/04-user-guide/12-graphx-conversion.html

Public-source checks: `triplets` is a lazy val (searching only `def triplets` misses it); `degrees`, `inDegrees`, `outDegrees` omit zero-degree vertices and cast count to Int. Fill zeros via a left join if complete vertex coverage is needed. `asReversed()` preserves edge attributes. `asUndirected()` adds reversed copies, not a deduplicated undirected simple graph.

### Built-in PageRank

- Pinned wrapper: https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/PageRank.scala
- Explanation/user guide: https://graphframes.io/04-user-guide/03-centralities.html

`maxIter` selects fixed-iteration bundled GraphX implementation; `tol` selects convergence implementation. Do not set both. Output is a GraphFrame with rank vertices and edge weights. The wrapper materializes vertices and edges. This is an API/backend comparison, not pure RDD-vs-native-DataFrame PageRank. Documentation normalization descriptions can be stale; for a code-only comparison avoid promising sum=1 and state the selected implementation’s convention.

### Connected components

- https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/ConnectedComponents.scala
- https://graphframes.io/04-user-guide/05-traversals.html

Supported choices `graphx`, `two_phase`, `randomized_contraction`; deprecated `graphframes` aliases `two_phase`. Native choices use DataFrame algorithms; `graphx` calls bundled GraphX. Checkpoint and resource parameters belong in the comparison. Compare partitions up to relabeling, not raw labels. Local checkpoints trade fault recovery for convenience; do not claim them equivalent to durable checkpoints.

### Label propagation

- https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/LabelPropagation.scala
- https://graphframes.io/04-user-guide/06-graph-clustering.html

`setAlgorithm("graphx")` vs `setAlgorithm("graphframes")`. The native source currently uses directed message propagation by default, unlike a naive assumption of undirected GraphX voting; label tie rules also matter. Do not conclude identical LPA semantics merely from equal iteration counts. Heuristic community partitions are not a unique ground truth.

### SCC and triangle count

- SCC wrapper: https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/StronglyConnectedComponents.scala
- TriangleCount: https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/TriangleCount.scala

SCC invokes bundled GraphX and needs `maxIter`. TriangleCount has native `exact` and `approx` options; approximate version uses Theta sketches and needs Spark >=4.1. It canonicalizes undirected endpoint pairs, removes self-loops and duplicate orientations. This is not the same workload as directed transfer 3-cycle multiplicity.

### BFS and shortest paths

- BFS source: https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/BFS.scala
- ShortestPaths: https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/ShortestPaths.scala
- Scala API: https://graphframes.io/api/scaladoc/org/graphframes/lib/ShortestPaths.html

BFS returns rows containing vertex/edge structs for **all globally shortest matching paths**, stopping at the first depth with any source/target match, subject to edge filter and maxPathLength. It is not per-pair shortest paths for every source/target combination. If source and target conditions overlap, 0-hop rows win globally. `shortestPaths` returns distance maps **to landmark vertices**, not path sequences. It has `graphx` and native `graphframes` choices and `setIsDirected`. Do not silently substitute distances for BFS path enumeration.

### Pregel and aggregateMessages

- Pregel exact API: https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/Pregel.scala
- Guide: https://graphframes.io/04-user-guide/10-pregel.html
- AggregateMessages source: https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/AggregateMessages.scala
- Guide: https://graphframes.io/04-user-guide/09-aggregate-messages.html

Native Pregel builds messages/aggregation/vertex-state updates using SQL Columns. `setEarlyStopping(true)` checks absence of non-null messages via an action. Since v0.12, edge attributes are not implicitly included: if using `Pregel.edge("amount")`, call `requiredEdgeColumns("amount")`. The migration comment in code accidentally mentions a destination-column method; the actual source method is `requiredEdgeColumns`.

### Motif DSL

- https://graphframes.io/04-user-guide/04-motif-finding.html
- Parser and execution on pinned GraphFrame source above.

Named elements do not automatically mean distinct vertices: filter distinctness. Pattern terms translate into joins; fewer explicit join calls do not imply fewer physical joins. Duplicate edges produce multiplicity. Negation must use anonymous edges in negative terms. Latest guide supports bounded variable-length and undirected patterns, but examples should use basic fixed directed syntax for a conservative comparison.

## Scala examples for notebook authors

The following are original illustrative snippets. Assume `spark`, `import spark.implicits._`, `import org.apache.spark.sql.functions._`, and `gf: org.graphframes.GraphFrame` with Long `id`, edge columns `src,dst,amount`. They are code comparisons, not new measured results. In a full notebook define input before these cells.

### Incoming amount with aggregateMessages

```scala
// GraphFrames API: native DataFrame message passing.
import org.graphframes.lib.AggregateMessages
val incoming = gf.aggregateMessages
  .sendToDst(AggregateMessages.edge("amount"))
  .agg(sum(AggregateMessages.msg).as("incoming_amount"))
// Message aggregates omit vertices receiving no messages; normalize if the contract includes all V.
val allIncoming = gf.vertices.select("id")
  .join(incoming, Seq("id"), "left")
  .na.fill(0.0, Seq("incoming_amount"))
```

### Weighted SSSP via GraphFrames Pregel

```scala
// GraphFrames API, native relational Pregel; finite nonnegative amount interpreted as a cost.
import org.graphframes.lib.Pregel
val inf = Double.PositiveInfinity
val candidate = Pregel.src("distance") + Pregel.edge("amount")
val result = gf.pregel
  .withVertexColumn("distance", when(col("id") === 1L, 0.0).otherwise(inf),
    least(col("distance"), coalesce(Pregel.msg, lit(inf))))
  .sendMsgToDst(when(candidate < Pregel.dst("distance"), candidate))
  .requiredSrcColumns("distance")
  .requiredDstColumns("distance")
  .requiredEdgeColumns("amount")
  .aggMsgs(min(Pregel.msg))
  .setMaxIter(10)
  .setEarlyStopping(true)
  .setUseLocalCheckpoints(true)
  .run()
// At most 10 edge-relaxation rounds; not a promise of convergence on every graph.
```

Avoid implying transaction amount is automatically a meaningful shortest-path cost. For explanatory toy graph call it `cost` instead and adjust requiredEdgeColumns accordingly.

### Directed 3-cycle using motif DSL

```scala
// GraphFrames: explicit amount filter before pattern joins.
val qualified = org.graphframes.GraphFrame(
  gf.vertices, gf.edges.filter(col("amount") > 10000.0))
val cycleRows = qualified.find("(a)-[ab]->(b); (b)-[bc]->(c); (c)-[ca]->(a)")
  .filter("a.id < b.id AND a.id < c.id AND b.id != c.id")
val cycleCounts = cycleRows.select(col("a.id").as("a"), col("b.id").as("b"), col("c.id").as("c"))
  .groupBy("a", "b", "c").count()
// A is smallest ID to merge rotations. Reverse orientation remains a different directed cycle.
```

### BFS convenience API

```scala
// GraphFrames: return full path structures, not just distances.
val routes = gf.bfs.fromExpr("id = 1").toExpr("id = 4")
  .edgeFilter("amount > 0").maxPathLength(4).run()
```

### Missing GraphX-style name groupEdges composed with SQL

```scala
// GraphFrames equivalent for the stated contract: sum Double weights for parallel directed pairs.
val summedEdges = gf.edges.groupBy("src", "dst").agg(sum("amount").as("amount"))
val grouped = org.graphframes.GraphFrame(gf.vertices, summedEdges)
```

This preserves all vertices but discards other edge attributes unless aggregation rules are supplied. Floating sums may differ in reduction order. It is not arbitrary binary merge code like GraphX’s typed `(ED, ED) => ED` function.

### GraphX-style mask composed as topology membership

```scala
// GraphFrames: retain original graph attributes, mask vertices and directed edge keys by another graph.
val keepVertices = gf.vertices.join(other.vertices.select("id").distinct(), Seq("id"), "left_semi")
val keepPairs = other.edges.select("src", "dst").distinct()
val maskedEdges = gf.edges.join(keepPairs, Seq("src", "dst"), "left_semi")
  .join(keepVertices.select(col("id").as("src")), Seq("src"), "left_semi")
  .join(keepVertices.select(col("id").as("dst")), Seq("dst"), "left_semi")
val masked = org.graphframes.GraphFrame(keepVertices, maskedEdges)
```

Label this as a **topological key-membership mask**, preserving every matching original parallel transfer. Check exact GraphX parallel-edge multiplicity conventions before promising bit-for-bit general Graph.mask equivalence.

### No need to reimplement reverse in v0.12.3

```scala
val reversed = gf.asReversed()  // Native public method in this version.
val undirectedCopies = gf.asUndirected() // Adds reverse copies; not a simple-graph dedup.
```

### mapTriplets-style edge property rewrite

```scala
// GraphFrames triplets expose src, edge, dst structs; no named mapTriplets convenience method.
val rewrittenEdges = gf.triplets.select(
  col("edge.src").as("src"), col("edge.dst").as("dst"),
  (col("edge.amount") * lit(2.0)).as("amount"))
val rewritten = org.graphframes.GraphFrame(gf.vertices, rewrittenEdges)
```

Use `triplets` only if the expression needs vertex attributes; amount*2 alone should use edges.withColumn to avoid unnecessary joins. A clearer demonstration can use `(src.balance - dst.balance)` if those attributes exist. Schema and removed columns must be stated.

## Version / research cautions for final matrix

- Pin capability rows to v0.12.3 rather than treating live docs as immutable. Latest APIs and their default backends may change.
- Do not equate “native implementation absent” with “public API absent”. PR/SCC/SVD++ are important counterexamples.
- Do not equate “method name absent” with “task impossible”. DataFrame joins and GraphX Pregel/RDD primitives are expressive enough for many replacements.
- GraphX PartitionStrategy choices have no one-to-one GraphFrames API; `repartition(src)`/`repartition(dst)`/AQE are relational execution controls, not the same vertex-cut semantics.
- Neither GraphFrames nor GraphX should be described as a general transactional graph database with indexes; these are distributed graph analytics libraries on Spark.
- GraphFrames latest quick-start says GraphX deprecated in Spark4; avoid repeating without checking Spark4.2 primary status. The matrix should compare APIs, not unverified project-health claims.
- `gf_extra_algorithms.json` accompanies this note with exact minimal Scala calls, backend categories, alternative concepts and pinned URLs for seven extra methods.

## Research activity note

Web tool accessed the official guide and pinned raw sources. A few raw endpoints were cache misses in web; those were downloaded read-only from raw.githubusercontent.com using existing managed Python with escalated networking. Copies are in `tmp/compare_research/source`; no project runtime/library or AML input was changed. No snippets have been executed here.
