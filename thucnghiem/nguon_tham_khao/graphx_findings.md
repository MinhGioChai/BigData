# Findings GraphX và API đối chiếu

Kiểm tra ngày 26/10/2026. Phạm vi chính: Spark GraphX 4.2.0 và GraphFrames 0.12.3; không chạy benchmark. Code minh họa Scala tự viết, không phải kết quả thực nghiệm.

## Nguồn chính thức đã đọc

1. Spark 4.2.0 guide: https://spark.apache.org/docs/4.2.0/graphx-programming-guide.html
2. Spark Graph API 4.2.0: https://spark.apache.org/docs/4.2.0/api/scala/org/apache/spark/graphx/Graph.html
3. Spark GraphOps API, trang hiện tiêu đề 4.2.0: https://spark.apache.org/docs/latest/api/scala/org/apache/spark/graphx/GraphOps.html
4. Spark graphx.lib listing, tiêu đề 4.2.0: https://spark.apache.org/docs/latest/api/java/org/apache/spark/graphx/lib/package-summary.html
5. Spark Pregel 4.2.0 archive: https://archive.apache.org/dist/spark/docs/4.2.0/api/scala/org/apache/spark/graphx/Pregel%24.html
6. Spark ShortestPaths: https://spark.apache.org/docs/latest/api/java/org/apache/spark/graphx/lib/ShortestPaths.html
7. Spark TriangleCount: https://spark.apache.org/docs/latest/api/java/org/apache/spark/graphx/lib/TriangleCount.html
8. GraphFrames Scala GraphFrame API: https://graphframes.io/api/scaladoc/org/graphframes/GraphFrame.html
9. GraphFrames SVD++ Scala API: https://graphframes.io/api/scaladoc/org/graphframes/lib/SVDPlusPlus.html
10. GraphFrames conversions: https://graphframes.io/04-user-guide/12-graphx-conversion.html
11. GraphFrames BFS/traversals: https://graphframes.io/04-user-guide/05-traversals.html
12. GraphFrames Pregel: https://graphframes.io/04-user-guide/10-pregel.html
13. GraphFrames aggregateMessages: https://graphframes.io/04-user-guide/09-aggregate-messages.html
14. GraphFrames Python API (chỉ kiểm capability, code bộ mới vẫn Scala): https://graphframes.io/api/python/graphframes.html
15. Official Spark deprecation vote: https://lists.apache.org/thread/2nd08qpr8nwbtog5bgnpfgkn1r42cd5m

Các URL `latest` có thể đổi; một trang SVD++ `latest` hiện tiêu đề 4.1.2 trong khi GraphOps hiện 4.2.0. Đừng coi tất cả `latest` là snapshot đồng nhất. Các đường pinned4.2 API có một số cache miss qua web, nhưng pinned4.2 programming guide và Graph class đọc được.

## Kết luận đặc biệt quan trọng cho matrix

- **API có** khác **implementation native**. GraphFrames CÓ PageRank, SCC, SVD++, Pregel, aggregateMessages. Không ghi các hàm này là GraphX-only.
- Bảng https://graphframes.io/02-quick-start/02-quick-start.html có `No` cho GF PageRank/SCC/SVD++ và `Yes` cho GraphX BFS; không thể đọc bảng này thành danh sách public API chính xác. Hãy dùng Scala API / source / binary để đối chiếu.
- Binary GraphFrames0.12.3 có `svdPlusPlus`, `stronglyConnectedComponents`, `pregel`, `aggregateMessages`, `bfs`, `allPaths`, `kCore`, `asReversed`. Đã dùng javap EXIT0 trên bản copy jar trong tmp. Bằng chứng `graphframes_0123_public_api.txt`.
- **toGraphX của GF0.12.3 trả `org.apache.spark.graphframes.graphx.Graph`**, không phải `org.apache.spark.graphx.Graph` của Spark. Guide conversions vẫn có ví dụ import namespace cũ. Khi minh họa g.toGraphX, để compiler infer hoặc ghi đúng fork namespace; muốn Spark GraphX thì rebuild từ vertices/edges RDD rõ ràng.
- GF có `triplets` trực tiếp và `asReversed()`. Đừng ghi triplets hoặc reverse là chức năng GraphX-only.
- GF Pregel DataFrame-native: edge properties phải khai báo `requiredEdgeColumns(...)` từ0.12 khi tham chiếu `Pregel.edge(...)`.

## Matrix chức năng theo nhóm

| Chức năng | Spark GraphX | GraphFrames Scala | Cách đối chiếu code |
|---|---|---|---|
| Representation | `Graph[VD,ED]`, VertexRDD, EdgeRDD | vertices/edges DataFrames | Typed attributes vs schema/Column expressions |
| Vertex ID | VertexId = Long64 | ID cột DataFrame, String và integral IDs | Long mapping chỉ bắt buộc khi cần GraphX; không cast arbitrary String |
| Constructor | Graph(vertexRDD, edgeRDD, defaultVertexAttr) | GraphFrame(verticesDF, edgesDF) | GX có thể tạo missing vertex bằng default attr; validate endpoints khi so công bằng |
| Degrees | VertexRDD[Int] | DataFrame id + degree column | Cả hai cần bổ sung zero rows nếu muốn toàn universe |
| Triplets | RDD[EdgeTriplet] | DataFrame ba struct src/edge/dst | Cả hai có view, biểu thức xử lý khác |
| mapVertices/mapEdges | Named Graph methods | withColumn/select + GraphFrame mới | Tương đương mục tiêu thay thuộc tính, API không trùng tên |
| mapTriplets | Graph method, dùng srcAttr/dstAttr | triplets.select và dựng edges mới | GF không có method mapTriplets cùng signature |
| subgraph | Predicate trên vertex/edge triplet | filterVertices/filterEdges; find cho điều kiện sâu hơn | So cùng semantics giữ isolate hay drop isolate |
| reverse | `.reverse` | `.asReversed()` | Cả hai có builtin |
| mask | `.mask(other)` | Semi-join vertices/edges theo key rồi GraphFrame | Không có GraphFrame.mask cùng API; multigraph cần chốt semantics matching |
| groupEdges | `.partitionBy(...).groupEdges(merge)` | edges.groupBy(src,dst).agg(...) | GX groupEdges đòi partitionBy; chọn aggregation cùng định nghĩa |
| joinVertices | Typed RDD join | vertices.join table rồi rebuild graph | Join keys phải unique để tránh nhân bản vertex |
| aggregateMessages | EdgeContext + sendToSrc/sendToDst + associative merge | Builder sendToSrc/sendToDst + SQL agg | Cả hai có primitive |
| Pregel | vprog/sendMsg/mergeMsg functions | withVertexColumn/sendMsg/aggMsgs expressions | Cả hai có; khác representation và active-message semantics/options |
| partition controls | RandomVertexCut/CanonicalRandomVertexCut/EdgePartition1D/2D | DataFrame.repartition, Spark SQL/AQE | Repartition(src) không phải implementation tương đương EdgePartition2D |
| PageRank/personalized | Builtin | Public builtin; backend cần ghi rõ | Ít code không chứng minh independent native DataFrame kernel |
| CC/SCC/LPA | Builtin library | Public builtin builders | CC labels canonical; LPA tie-breaking có thể khác |
| shortestPaths | Builtin khoảng cách TO landmarks | Builder, nhiều backends trong bản mới | Khoảng cách không phải rows của full path |
| triangleCount | Builtin triangle không giữ hướng/multiplicity gốc | Builtin | Không dùng để thay AML directed 3-cycle |
| SVD++ | graphx.lib.SVDPlusPlus | svdPlusPlus builder (EXPERIMENTAL) | Không là ví dụ GF thiếu tính năng; input bipartite ratings |
| Motif DSL find | Không có builtin pattern DSL tương ứng | find DSL | GX viết RDD joins; không nói GraphX không thể tìm pattern |
| BFS from/to-expression | Không có public Graph/GraphOps `.bfs` builder tương ứng | bfs builder | GX tự triển khai với RDD/Pregel; phải nói rõ distance vs all paths |

Lưu ý groupEdges được Graph API mô tả cần repartition trước; triangle count mặc định canonicalizes self-cycles/direction/duplicates. Cả hai là thay đổi semantics dữ liệu nên không dùng nhầm cho transfers có hướng.

## Cấu trúc code chung minh họa

Hai graph phải dùng cùng vertices/edges, attributes rõ ràng. Ví dụ không cần AML hay project classes:

```scala
// Dùng chung: schema logical, không phải số đo AML.
case class Account(name: String, active: Boolean)
case class Tx(eid: Long, amount: Double)

// GraphX: Spark GraphX namespace.
import org.apache.spark.graphx._
val gx: Graph[Account, Tx] = Graph(
  sc.parallelize(Seq(1L -> Account("A",true), 2L -> Account("B",true), 3L -> Account("C",true))),
  sc.parallelize(Seq(Edge(1L,2L,Tx(101L,12000.0)),
    Edge(2L,3L,Tx(102L,13000.0)), Edge(3L,1L,Tx(103L,14000.0)))),
  Account("unknown",false))

// GraphFrames: Scala DataFrame API.
import org.graphframes.GraphFrame
import spark.implicits._
val v = Seq((1L,"A",true),(2L,"B",true),(3L,"C",true)).toDF("id","name","active")
val e = Seq((101L,1L,2L,12000.0),(102L,2L,3L,13000.0),(103L,3L,1L,14000.0))
  .toDF("eid","src","dst","amount")
val gf = GraphFrame(v,e)
```

Mẫu tổng quát constructor không được xem là code đã chạy trên máy; parent có thể compile hoặc chỉ đánh dấu illustration theo yêu cầu người dùng.

## Thay motif DSL bằng GraphX RDD joins

Contract: mỗi hop amount>10000; 3 distinct vertices; rotations canonical bằng vertex nhỏ nhất; giữ reverse orientation; multiplicity đếm từng transaction eid. Code bên dưới tự viết, chỉ minh họa API.

```scala
// GraphFrames: pattern nêu trực tiếp quan hệ giữa các biến.
import org.apache.spark.sql.functions._
val qgf = GraphFrame(gf.vertices, gf.edges.filter(col("amount") > 10000.0))
val gfCycles = qgf.find("(a)-[ab]->(b); (b)-[bc]->(c); (c)-[ca]->(a)")
  .filter("a.id < b.id AND a.id < c.id AND b.id != c.id")
  .select(col("a.id").as("a"),col("b.id").as("b"),col("c.id").as("c"))
  .groupBy("a","b","c").count()

// GraphX: tự tạo keyed RDD, join đường đi rồi join cạnh đóng vòng.
val qualifying = gx.edges.filter(e => e.attr.amount > 10000.0 && e.srcId != e.dstId)
val incoming = qualifying.map(e => (e.dstId,e.srcId)) // B -> A
val outgoing = qualifying.map(e => (e.srcId,e.dstId)) // B -> C
val paths = incoming.join(outgoing)
  .map { case (b,(a,c)) => (a,b,c) }
  .filter { case (a,b,c) => a < b && a < c && b != c }
val closing = qualifying.map(e => ((e.srcId,e.dstId),1L)) // (C,A)
val gxCycles = paths.map { case (a,b,c) => ((c,a),(a,b,c)) }
  .join(closing)
  .map { case (_, (cycle,_)) => (cycle,1L) }
  .reduceByKey(_+_)
```

GraphX không có pattern DSL, nhưng RDD joins vẫn biểu đạt được cùng bài toán. GF source ít bước tường minh; không suy physical join count bằng0 hoặc runtime luôn nhanh hơn.

## Thay BFS convenience API bằng GraphX RDD frontier

GF builder hỗ trợ tập from/to expressions và trả các rows biểu diễn shortest paths. GraphX ShortestPaths builtin trả khoảng cách đến landmarks, không thay trực tiếp rows đó. Mẫu sau chỉ minh họa **một source ID, một target ID, paths có hướng và không trọng số**, trả node/edge-ID sequences; so được với GF BFS đã chuẩn hóa sang cùng representation. Không giả bộ cover toàn bộ builder API.

```scala
// GraphFrames: all shortest edge paths giữa source=1 và target=3, tối đa4hops.
val gfPaths = gf.bfs.fromExpr("id = 1").toExpr("id = 3")
  .edgeFilter("amount > 10000").maxPathLength(4).run()

// GraphX: không có Graph.bfs builder; tự mở frontier theo từng mức.
import org.apache.spark.rdd.RDD
import scala.reflect.ClassTag
case class Route(nodes: Vector[VertexId], edges: Vector[Long])
def bfsAllShortest[VD: ClassTag](g: Graph[VD,Tx], source: VertexId,
    target: VertexId, maxHops: Int): RDD[Route] = {
  require(maxHops >= 0)
  val out = g.edges.filter(_.attr.amount > 10000.0)
    .map(e => (e.srcId,(e.dstId,e.attr.eid)))
  // Seed từ vertices có thật để source không tồn tại trả empty.
  var frontier = g.vertices.filter(_._1 == source)
    .map { case (id,_) => (id,Route(Vector(id),Vector.empty)) }
  var matches: RDD[Route] = g.vertices.sparkContext.emptyRDD[Route]
  var depth = 0
  var done = false
  while (!done) {
    matches = frontier.filter(_._1 == target).values
    if (!matches.isEmpty() || depth == maxHops || frontier.isEmpty()) done = true
    else {
      frontier = frontier.join(out)
        .filter { case (_, (path,(next,_))) => !path.nodes.contains(next) }
        .map { case (_, (path,(next,eid))) =>
          (next,Route(path.nodes :+ next,path.edges :+ eid)) }
      depth += 1
    }
  }
  matches
}
val gxPaths = bfsAllShortest(gx,1L,3L,4)
```

`eid` cần unique để phân biệt parallel edges. Không dùng global visited set nếu muốn giữ mọi equal-shortest path; code giữ từng path, tránh lặp vertex trong một path. Số paths có thể bùng nổ; mẫu này không là production recommendation hoặc performance-optimized BFS. Một Pregel distance-only implementation sẽ ngắn hơn nhưng output không tương đương GF path rows; không được che sự khác nhau đó khi so LOC.

## GraphX named operators và cách diễn đạt trong GF

```scala
// GraphX mapTriplets: truy cập typed source/destination attributes.
val gxWeighted = gx.mapTriplets(t =>
  if (t.srcAttr.active && t.dstAttr.active) t.attr.amount else 0.0)

// GraphFrames: triplets -> select edge table -> GraphFrame mới.
val edgesWeighted = gf.triplets.select(
  col("src.id").as("src"),col("dst.id").as("dst"),
  when(col("src.active") && col("dst.active"),col("edge.amount"))
    .otherwise(lit(0.0)).as("weight"))
val gfWeighted = GraphFrame(gf.vertices,edgesWeighted)

// GraphX groupEdges: partition trước, merge amount song song.
val summedGX = gx.mapEdges(_.attr.amount)
  .partitionBy(PartitionStrategy.EdgePartition2D)
  .groupEdges(_+_)

// GraphFrames: relational aggregation, tên method groupEdges không có.
val summedEdges = gf.edges.groupBy("src","dst").agg(sum("amount").as("amount"))
val summedGF = GraphFrame(gf.vertices,summedEdges)
```

Hai examples là transformation đổi schema/attribute có chủ ý. Đừng ngầm cộng/group transfers trước motif hoặc transactional degree. `partitionBy(EdgePartition2D)` và `DataFrame.repartition("src")` có mục tiêu phân chia dữ liệu nhưng không cùng strategy/topology replication semantics.

## Không được claim

1. “GraphFrames không có Pregel, aggregateMessages, SVD++, SCC hoặc triplets.” Sai với public APIs đã xác minh.
2. “GraphX không thể BFS/motif.” Chỉ thiếu convenience DSL/builder tương ứng; có thể tự implement.
3. “BFS = shortestPaths = directed3cycle = triangleCount.” Khác output/ngữ nghĩa.
4. “GF toGraphX trả trực tiếp Spark GraphX type.” GF0.12.3 dùng fork namespace riêng.
5. “Long ID là bắt buộc với GF.” GF hỗ trợ non-Long IDs; conversion sang GraphX có indexing cost.
6. “GF Pregel dùng SQL nên mọi builtin GF đều native SQL.” Mỗi algorithm có backend riêng.
7. “Ít dòng/ít join tường minh chứng minh nhanh.” Chỉ là source-level expressiveness.
8. “GraphX deprecated đồng nghĩa đã bị xóa khỏi4.2.” API vẫn hiện hữu; deprecation/maintenance khác removal.

## Bằng chứng local bổ sung

- tmp/compare_research/graphframes_0123_public_api.txt: javap GraphFrame, EXIT0.
- Jar review copy chỉ là file tạm, không đính kèm deliverable; không sửa cache nguồn.
- public API gồm cả `svdPlusPlus()` và `toGraphX()` đúng fork type như trên.

