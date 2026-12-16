// Tổng hợp code so sánh Scala. Mỗi chương giữ object scope riêng.
// Chỉ định nghĩa, không gọi hàm; ví dụ không phải benchmark đã thực thi.


// ========================================================================
// code/00_Khoi_tao_va_kien_truc.scala
// Khởi tạo kiểu dữ liệu và kiến trúc
// Teaching comparison only. Definitions are not invoked.
object Comparison00 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX: thuộc tính có kiểu Scala; ID là Long.
   def gxCreate(spark: SparkSession): GX = {
     val vs = spark.sparkContext.parallelize(
       Seq((1L,("An",34)), (2L,("Binh",29)), (3L,("Chi",41))))
     val es = spark.sparkContext.parallelize(
       Seq(Edge(1L,2L,12000.0), Edge(2L,3L,13000.0)))
     Graph(vs,es,("unknown",0))
   }
  
  
  // GraphFrames: thuộc tính là cột DataFrame với schema.
   def gfCreate(spark: SparkSession): GraphFrame = {
     import spark.implicits._
     val vs = Seq((1L,"An",34),(2L,"Binh",29),(3L,"Chi",41))
       .toDF("id","name","age")
     val es = Seq((1L,2L,12000.0),(2L,3L,13000.0))
       .toDF("src","dst","amount")
     GraphFrame(vs,es)
   }
  
  
  // GraphX: phải gán Long; giữ String ID trong vertex attribute.
   def gxStringIds(sc: SparkContext): Graph[String,Double] = {
     val accounts = Seq("A","B","C")
     val mapping = accounts.sorted.zipWithIndex.map {
       case (account,i) => account -> (i.toLong + 1L) }.toMap
     val vs = sc.parallelize(accounts.map(a => (mapping(a),a)))
     val es = sc.parallelize(Seq(("A","B"),("B","C")))
       .map { case (s,d) => Edge(mapping(s),mapping(d),1.0) }
     Graph(vs,es,"")
   }
  
  
  // GraphFrames: String IDs hợp lệ, endpoints cùng kiểu.
   def gfStringIds(spark: SparkSession): GraphFrame = {
     import spark.implicits._
     val vertices = Seq("A","B","C").toDF("id")
     val edges = Seq(("A","B"),("B","C")).toDF("src","dst")
     GraphFrame(vertices,edges)
   }
}


// ========================================================================
// code/01_Degree_Thuoc_tinh_Triplets.scala
// Degree thuộc tính triplets và hàng xóm
// Teaching comparison only. Definitions are not invoked.
object Comparison01 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX: VertexRDD[Int] -> bảng; fill 0 cho ID thiếu.
   def gxDegree(g: GX, spark: SparkSession, metric: String): DataFrame = {
     import spark.implicits._
     val values = metric match {
       case "in_degree" => g.inDegrees
       case "out_degree" => g.outDegrees
       case "degree" => g.degrees
     }
     val partial = values.map { case (id,d) => (id,d.toLong) }
       .toDF("id",metric)
     val ids = g.vertices.map(_._1).toDF("id")
     ids.join(partial,Seq("id"),"left").na.fill(0L,Seq(metric))
   }
  
  
  // GraphFrames: cùng output contract, thêm zero bằng left join.
   def gfDegree(g: GraphFrame, metric: String): DataFrame = {
     val partial = metric match {
       case "in_degree" => g.inDegrees.withColumnRenamed("inDegree",metric)
       case "out_degree" => g.outDegrees.withColumnRenamed("outDegree",metric)
       case "degree" => g.degrees
     }
     g.vertices.select("id").join(partial,Seq("id"),"left")
       .select(col("id"),coalesce(col(metric).cast("long"),lit(0L)).as(metric))
   }
  
  
  // GraphX: phép biến đổi typed vertex property.
   def gxAge(g: GX): GX =
     g.mapVertices { case (_, (name,age)) => (name,age + 1) }
  
  
  // GraphFrames: thay cột rồi dựng graph mới.
   def gfAge(g: GraphFrame): GraphFrame = {
     val updated = g.vertices.withColumn("age",col("age") + 1)
     GraphFrame(updated,g.edges)
   }
  
  
  // GraphX: callback xử lý Edge[Double].
   def gxScaleAmount(g: GX, factor: Double): GX =
     g.mapEdges(e => e.attr * factor)
  
  
  // GraphFrames: biểu thức cột SQL.
   def gfScaleAmount(g: GraphFrame, factor: Double): GraphFrame =
     GraphFrame(g.vertices,g.edges.withColumn("amount",col("amount") * factor))
  
  
  // GraphX: srcAttr/dstAttr có kiểu tuple Scala.
   def gxTripletAmount(g: GX): GX =
     g.mapTriplets(t => t.attr + t.srcAttr._2 + t.dstAttr._2)
  
  
  // GraphFrames có triplets; không cần tự join ba bảng ở đây.
   def gfTripletAmount(g: GraphFrame): GraphFrame = {
     val edges = g.triplets.select(col("edge.src").as("src"),
       col("edge.dst").as("dst"),
       (col("edge.amount") + col("src.age") + col("dst.age")).as("amount"))
     GraphFrame(g.vertices,edges)
   }
  
  
  // GraphX: giữ Array[(VertexId, vertexAttr)].
   def gxNeighbors(g: GX) =
     g.collectNeighbors(EdgeDirection.Out)
  
  
  // GraphFrames: thay collectNeighbors bằng join và aggregation.
   def gfNeighbors(g: GraphFrame): DataFrame =
     g.edges.alias("e").join(g.vertices.alias("v"),
       col("e.dst") === col("v.id"))
       .groupBy(col("e.src").as("id"))
       .agg(collect_list(struct(col("v.id"),col("v.name"),col("v.age")))
         .as("neighbors"))
}


// ========================================================================
// code/02_Cau_truc_va_ham_thieu_ten.scala
// Structural operators và cách viết thay thế
// Teaching comparison only. Definitions are not invoked.
object Comparison02 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX: hai predicate trong một subgraph call.
   def gxSubgraph(g: GX): GX =
     g.subgraph(epred = e => e.attr > 10000.0,
       vpred = (_, person) => person._2 >= 30)
  
  
  // GraphFrames: filterVertices cũng loại edges chạm vertex bị bỏ.
   def gfSubgraph(g: GraphFrame): GraphFrame =
     g.filterVertices("age >= 30").filterEdges("amount > 10000")
  
  
  // GraphX có reverse.
   def gxReverse(g: GX): GX = g.reverse
  
  
  // GraphFrames v0.12.3 có asReversed, không phải thiếu chức năng.
   def gfReverse(g: GraphFrame): GraphFrame = g.asReversed()
  
  
  // GraphX: partition trước để parallel edges cùng edge partition.
   def gxGroupEdges(g: GX): GX =
     g.partitionBy(PartitionStrategy.EdgePartition2D).groupEdges(_ + _)
  
  
  // GraphFrames không có method groupEdges cùng tên; SQL là thay thế.
   def gfGroupEdges(g: GraphFrame): GraphFrame = {
     val grouped = g.edges.groupBy("src","dst")
       .agg(sum("amount").as("amount"))
     GraphFrame(g.vertices,grouped)
   }
  
  
  // GraphX: attributes lấy từ graph bên trái.
   def gxMask(left: GX, right: GX): GX = left.mask(right)
  
  
  // GraphFrames: viết lại bằng semi joins trên simple graphs.
   def gfMask(left: GraphFrame, right: GraphFrame): GraphFrame = {
     val v = left.vertices.join(right.vertices.select("id"),Seq("id"),"left_semi")
     val keys = right.edges.select("src","dst").distinct()
     val edges = left.edges.join(keys,Seq("src","dst"),"left_semi")
       .join(v.select(col("id").as("src")),Seq("src"),"left_semi")
       .join(v.select(col("id").as("dst")),Seq("dst"),"left_semi")
     GraphFrame(v,edges)
   }
  
  
  // GraphX: joinVertices giữ cấu trúc và vertex chưa có bản ghi mới.
   def gxJoinAge(g: GX, delta: RDD[(VertexId,Int)]): GX =
     g.joinVertices(delta) { case (_, (name,age),extra) => (name,age+extra) }
  
  
  // GraphFrames: left join bảng thuộc tính rồi dựng graph mới.
   def gfJoinAge(g: GraphFrame, delta: DataFrame): GraphFrame = {
     val updated = g.vertices.join(delta,Seq("id"),"left")
       .select(col("id"),col("name"),
         (col("age") + coalesce(col("delta"),lit(0))).as("age"))
     GraphFrame(updated,g.edges)
   }
}


// ========================================================================
// code/03_AggregateMessages.scala
// Message passing cùng bài toán
// Teaching comparison only. Definitions are not invoked.
object Comparison03 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX: message có kiểu Double; callback gọi sendToDst.
   def gxIncomingAmount(g: GX) =
     g.aggregateMessages[Double](ctx => ctx.sendToDst(ctx.attr), _ + _)
  
  
  // GraphFrames có aggregateMessages native DataFrame.
   def gfIncomingAmount(g: GraphFrame): DataFrame = {
     val AM = org.graphframes.lib.AggregateMessages
     g.aggregateMessages.sendToDst(AM.edge("amount"))
       .agg(sum(AM.msg).as("incoming_amount"))
   }
}


// ========================================================================
// code/04_Pregel_va_lap.scala
// Pregel và custom iterative computation
// Teaching comparison only. Definitions are not invoked.
object Comparison04 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX: state Double, message Double, active edges theo Out.
   def gxSSSP(g: GX, source: VertexId, maxRounds: Int) = {
     val initial = g.mapVertices((id,_) =>
       if (id == source) 0.0 else Double.PositiveInfinity)
     org.apache.spark.graphx.Pregel(initial,Double.PositiveInfinity,
       maxRounds,EdgeDirection.Out)(
       (_,distance,message) => math.min(distance,message),
       e => if (e.srcAttr + e.attr < e.dstAttr)
         Iterator((e.dstId,e.srcAttr + e.attr)) else Iterator.empty,
       (a,b) => math.min(a,b))
   }
  
  
  // GraphFrames: state và messages là SQL columns.
   def gfSSSP(g: GraphFrame, source: Long, maxRounds: Int): DataFrame = {
     val P = org.graphframes.lib.Pregel
     g.pregel.withVertexColumn("distance",
       when(col("id") === source,0.0).otherwise(Double.PositiveInfinity),
       least(col("distance"),coalesce(P.msg,lit(Double.PositiveInfinity))))
       .sendMsgToDst(when(P.src("distance") + P.edge("amount") < P.dst("distance"),
         P.src("distance") + P.edge("amount")))
       .aggMsgs(min(P.msg)).requiredSrcColumns("distance")
       .requiredDstColumns("distance").requiredEdgeColumns("amount")
       .setMaxIter(maxRounds).setCheckpointInterval(2)
       .setUseLocalCheckpoints(true).run()
   }
}


// ========================================================================
// code/05_Thuat_toan_builtin.scala
// Built-in algorithms và backend
// Teaching comparison only. Definitions are not invoked.
object Comparison05 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX: có staticPageRank trực tiếp.
   def gxPageRank(g: GX) = g.staticPageRank(10,0.15)
  
  
  // GraphFrames API có PageRank; backend v0.12.3 là bundled GraphX.
   def gfPageRank(g: GraphFrame): GraphFrame =
     g.pageRank.maxIter(10).resetProbability(0.15).run()
  
  
  // GraphX: builtin CC; ID component theo min label.
   def gxCC(g: GX) = g.connectedComponents()
  
  
  // GraphFrames: chọn rõ thuật toán native two_phase.
   def gfCC(g: GraphFrame): DataFrame =
     g.connectedComponents.setAlgorithm("two_phase")
       .setUseLocalCheckpoints(true).run()
  
  
  // GraphX: SCC với giới hạn số iteration.
   def gxSCC(g: GX) = g.stronglyConnectedComponents(20)
  
  
  // GraphFrames CÓ SCC public API, qua bundled GraphX.
   def gfSCC(g: GraphFrame): DataFrame =
     g.stronglyConnectedComponents.maxIter(20).run()
  
  
  // GraphX: dùng module lib thay vì giả định GraphOps có .labelPropagation.
   def gxLPA(g: GX) =
     org.apache.spark.graphx.lib.LabelPropagation.run(g,5)
  
  
  // GraphFrames: công khai backend graphx; fork có tie-break riêng.
   def gfLPA(g: GraphFrame): DataFrame =
     g.labelPropagation.setAlgorithm("graphx").maxIter(5).run()
  
  
  // GraphX: canonicalize loại self-loop/parallel edges trong đường builtin.
   def gxTriangles(g: GX) =
     org.apache.spark.graphx.lib.TriangleCount.run(g)
  
  
  // GraphFrames: explicit exact counting trên graph vô hướng đơn.
   def gfTriangles(g: GraphFrame): DataFrame =
     g.triangleCount.setAlgorithm("exact").run()
  
  
  // GraphX: khoảng cách TO landmarks, không là array đường đi.
   def gxDistances(g: GX) =
     org.apache.spark.graphx.lib.ShortestPaths.run(g,Seq(3L,5L))
  
  
  // GraphFrames: ép graphx backend để công khai lựa chọn.
   def gfDistances(g: GraphFrame): DataFrame =
     g.shortestPaths.landmarks(Seq(3L,5L)).setAlgorithm("graphx").run()
}


// ========================================================================
// code/06_Motif_DSL_va_RDD_Joins.scala
// Motif DSL và manual RDD joins
// Teaching comparison only. Definitions are not invoked.
object Comparison06 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX không có find DSL: viết pattern bằng keyed edge-RDD joins.
   def gxMotif(g: GX): RDD[((Long,Long,Long),Long)] = {
     val e = g.edges.filter(_.attr > 10000.0)
     val incoming = e.map(x => (x.dstId,x.srcId))
     val outgoing = e.map(x => (x.srcId,x.dstId))
     val paths = incoming.join(outgoing)
       .map { case (b,(a,c)) => (a,b,c) }
       .filter { case (a,b,c) => a < b && a < c && b != c }
     val closing = e.map(x => ((x.srcId,x.dstId),1L))
     paths.map { case (a,b,c) => ((c,a),(a,b,c)) }.join(closing)
       .map { case (_, (cycle,_)) => (cycle,1L) }.reduceByKey(_ + _)
   }
  
  
  // GraphFrames: builtin motif DSL, joins ẩn trong physical plan.
   def gfMotif(g: GraphFrame): DataFrame = {
     val filtered = GraphFrame(g.vertices,g.edges.filter("amount > 10000"))
     filtered.find("(a)-[ab]->(b); (b)-[bc]->(c); (c)-[ca]->(a)")
       .filter("a.id < b.id AND a.id < c.id AND b.id != c.id")
       .select(col("a.id").as("a"),col("b.id").as("b"),col("c.id").as("c"))
       .groupBy("a","b","c").agg(count(lit(1)).as("triplets"))
   }
}


// ========================================================================
// code/07_BFS_va_duong_di.scala
// BFS shortest distance và path semantics
// Teaching comparison only. Definitions are not invoked.
object Comparison07 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX không có public bfs builder như GraphFrames.
   // RDD BFS dưới đây dùng edge view GraphX; chỉ cho simple directed graph.
   def gxBFS(g: GX, source: Long, target: Long,
       maxDepth: Int): RDD[Vector[Long]] = {
     val sc = g.vertices.sparkContext
     if (source == target) return sc.parallelize(Seq(Vector(source)))
     val edges = g.edges.map(e => (e.srcId,e.dstId)).distinct()
     var frontier = sc.parallelize(Seq(Vector(source)))
     var answer = sc.emptyRDD[Vector[Long]]
     var depth = 0
     while (depth < maxDepth && answer.isEmpty() && !frontier.isEmpty()) {
       val next = frontier.map(p => (p.last,p)).join(edges)
         .filter { case (_, (p,dst)) => !p.contains(dst) }
         .map { case (_, (p,dst)) => p :+ dst }.cache()
       answer = next.filter(_.last == target)
       if (answer.isEmpty()) frontier = next else frontier = sc.emptyRDD
       depth += 1
     }
     answer
   }
  
  
  // GraphFrames: BFS builder trả columns from,e0,v1,...,to.
   def gfBFS(g: GraphFrame): DataFrame =
     g.bfs.fromExpr("id = 1").toExpr("id = 5")
       .maxPathLength(4).run()
  
  
  // GraphX: mở frontier theo depth, thu matches ở mọi depth.
   def gxAllPaths(g: GX): RDD[Vector[Long]] = {
     val sc = g.vertices.sparkContext
     val edges = g.edges.map(e => (e.srcId,e.dstId)).distinct()
     var frontier = g.vertices.filter(_._1 == 1L).map(x => Vector(x._1))
     var result = sc.emptyRDD[Vector[Long]]
     for (_ <- 1 to 4) {
       val next = frontier.map(p => (p.last,p)).join(edges)
         .filter { case (_, (p,d)) => !p.contains(d) }
         .map { case (_, (p,d)) => p :+ d }
       result = result.union(next.filter(_.last == 5L))
       frontier = next.filter(_.last != 5L)
     }
     result
   }
  
  
  // GraphFrames có allPaths riêng ngoài BFS.
   def gfAllPaths(g: GraphFrame): DataFrame =
     g.allPaths.fromExpr("id = 1").toExpr("id = 5")
       .maxPathLength(4).setIsDirected(true)
       .setUseLocalCheckpoints(true).run()
}


// ========================================================================
// code/08_Phan_vung_Cache_Execution.scala
// Partition cache execution và optimizer
// Teaching comparison only. Definitions are not invoked.
object Comparison08 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX: chiến lược edge partition, liên quan vertex replication/routing.
   def gxPartition(g: GX): GX =
     g.partitionBy(PartitionStrategy.EdgePartition2D,4)
  
  
  // GraphFrames: phân vùng hai DataFrame theo columns.
   // Đây KHÔNG phải EdgePartition2D tương đương.
   def gfPartition(g: GraphFrame): GraphFrame =
     GraphFrame(g.vertices.repartition(4,col("id")),
       g.edges.repartition(4,col("src")))
  
  
  // GraphX: RDD graph, cache chỉ đánh dấu khi chưa có action.
   def gxCacheExample(g: GX): Unit = {
     g.cache()
     g.vertices.count(); g.edges.count()
     g.unpersist(blocking = true)
   }
  
  
  // GraphFrames: cache hai DataFrame; action mới buộc tính.
   def gfCacheExample(g: GraphFrame): Unit = {
     g.cache()
     g.vertices.count(); g.edges.count()
     g.unpersist(blocking = true)
   }
  
  
  // GraphX: lineage RDD; Spark UI cung cấp stages/tasks.
   def gxLineage(g: GX): String =
     g.vertices.toDebugString + "\n" + g.edges.toDebugString
  
  
  // GraphFrames: explain SQL plan cho DataFrame cụ thể.
   def gfPlan(g: GraphFrame): Unit =
     g.edges.groupBy("dst").count().explain("formatted")
}


// ========================================================================
// code/09_ID_Conversion_va_namespace.scala
// Chuyển đổi ID và GraphX namespace
// Teaching comparison only. Definitions are not invoked.
object Comparison09 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // Spark GraphX thật: dựng từ RDD rõ ràng để tránh fork-type mismatch.
   def gfToSparkGX(g: GraphFrame): Graph[Row,Row] = {
     val vs = g.vertices.rdd.map(r => (r.getAs[Long]("id"),r))
     val es = g.edges.rdd.map(r =>
       Edge(r.getAs[Long]("src"),r.getAs[Long]("dst"),r))
     Graph(vs,es,null.asInstanceOf[Row])
   }
  
  
  // GraphFrames v0.12.3: toGraphX trả type trong bundled fork.
   def gfToBundledGX(g: GraphFrame) = g.toGraphX
   // Inferred type: org.apache.spark.graphframes.graphx.Graph[Row,Row]
   // Không gán vào org.apache.spark.graphx.Graph[Row,Row].
}


// ========================================================================
// code/10_Thuat_toan_nang_cao.scala
// K-core MIS PIC và các thuật toán nâng cao
// Teaching comparison only. Definitions are not invoked.
object Comparison10 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX: tự viết iterative peeling, không có g.kCore builtin.
   def gxFixedKCore(g: GX, k: Int) = {
     require(k >= 0)
     val pairs = g.edges.filter(e => e.srcId != e.dstId)
       .map(e => (math.min(e.srcId,e.dstId),math.max(e.srcId,e.dstId)))
       .distinct().map { case (a,b) => Edge(a,b,1) }
     var current = Graph(g.vertices,pairs,("unknown",0))
     var changed = true
     while (changed) {
       val n = current.vertices.count()
       val tagged = current.outerJoinVertices(current.degrees) {
         case (_,person,d) => (person,d.getOrElse(0)) }
       val next = tagged.subgraph(vpred = (_,p) => p._2 >= k)
         .mapVertices((_,p) => p._1)
       changed = next.vertices.count() != n
       current = next
     }
     current.vertices.map(_._1)
   }
  
  
  // GraphFrames: native decomposition, rồi lọc fixed k.
   def gfFixedKCore(g: GraphFrame, k: Int): DataFrame = {
     val e = g.edges.filter(col("src") =!= col("dst"))
       .select(least(col("src"),col("dst")).as("src"),
         greatest(col("src"),col("dst")).as("dst")).distinct()
     GraphFrame(g.vertices,e).kCore.setUseLocalCheckpoints(true).run()
       .filter(col("kcore") >= k).select("id")
   }
  
  
  // GraphX thiếu named MIS builtin. Greedy DRIVER reference cho toy graph.
   // Không phải thuật toán distributed tương đương về hiệu năng.
   def gxGreedyMIS(g: GX): Set[Long] = {
     require(g.vertices.count() <= 1000L, "Toy reference only")
     val ids = g.vertices.map(_._1).collect().sorted
     val neighbors = g.edges.filter(e => e.srcId != e.dstId)
       .flatMap(e => Seq((e.srcId,e.dstId),(e.dstId,e.srcId)))
       .groupByKey().mapValues(_.toSet).collect().toMap
     var selected = Set.empty[Long]
     ids.foreach { id =>
       if (neighbors.getOrElse(id,Set.empty[Long]).intersect(selected).isEmpty)
         selected += id
     }
     selected
   }
  
  
  // GraphFrames: randomized distributed MIS, output v0.12.3 là các id chọn.
   def gfMIS(g: GraphFrame): DataFrame =
     g.maximalIndependentSet.setUseLocalCheckpoints(true).run(42L)
  
  
  // GraphX không có g.powerIterationClustering; dùng Spark MLlib riêng.
   def gxViaMLlibPIC(g: GX) = {
     val similarities = g.edges.map(e => (e.srcId,e.dstId,e.attr))
     new org.apache.spark.mllib.clustering.PowerIterationClustering()
       .setK(2).setMaxIterations(10).run(similarities).assignments
   }
  
  
  // GraphFrames cung cấp convenience wrapper tới Spark ML PIC.
   def gfPIC(g: GraphFrame): DataFrame =
     g.powerIterationClustering(k = 2,maxIter = 10,weightCol = Some("amount"))
  
  
  // GraphX: direct SVDPlusPlus module, cấu hình minh họa rõ ràng.
   def gxSVD(g: GX) = {
     val conf = new org.apache.spark.graphx.lib.SVDPlusPlus.Conf(
       10,5,0.0,5.0,0.007,0.007,0.005,0.015)
     org.apache.spark.graphx.lib.SVDPlusPlus.run(g.edges,conf)
   }
  
  
  // GraphFrames: wrapper tới bundled GraphX SVDPlusPlus.
   def gfSVD(g: GraphFrame) = {
     val ratings = GraphFrame(g.vertices,g.edges.withColumnRenamed("amount","weight"))
     val algorithm = ratings.svdPlusPlus.rank(10).maxIter(5)
       .minValue(0.0).maxValue(5.0).gamma1(0.007).gamma2(0.007)
       .gamma6(0.005).gamma7(0.015)
     val factors = algorithm.run()
     (factors,algorithm.loss)
   }
  
  
  // GraphX: bounded simple-cycle enumeration bằng edge-RDD joins.
   def gxCyclesBounded(g: GX, maxLength: Int): RDD[Vector[Long]] = {
     require(maxLength >= 2)
     val edges = g.edges.map(e => (e.srcId,e.dstId)).distinct()
     var paths = g.vertices.map(x => Vector(x._1))
     var cycles = g.vertices.sparkContext.emptyRDD[Vector[Long]]
     for (_ <- 1 to maxLength) {
       val expanded = paths.map(p => (p.last,p)).join(edges)
         .map { case (_, (p,d)) => (p,d) }
       val closed = expanded.filter { case (p,d) =>
         p.size >= 2 && d == p.head && p.head == p.min }
         .map { case (p,d) => p :+ d }
       cycles = cycles.union(closed)
       paths = expanded.filter { case (p,d) => !p.contains(d) }
         .map { case (p,d) => p :+ d }
     }
     cycles.distinct()
   }
  
  
  // GraphFrames: convenience API, đọc iteration bound của phiên bản.
   def gfCycles(g: GraphFrame): DataFrame =
     g.detectingCycles.setUseLocalCheckpoints(true).run()
  
  
  // GraphX: exact set propagation, chỉ toy/reference vì state có thể rất lớn.
   def gxExactHopNeighborhood(g: GX, hops: Int): RDD[(Long,Int)] = {
     require(hops >= 0)
     var state = g.mapVertices((id,_) => Set(id))
     for (_ <- 1 to hops) {
       val messages = state.aggregateMessages[Set[VertexId]](
         ctx => ctx.sendToSrc(ctx.dstAttr), (a,b) => a union b)
       state = state.outerJoinVertices(messages) {
         case (_,_,msg) => msg.getOrElse(Set.empty[VertexId]) }
     }
     state.vertices.map { case (id,reachable) => (id,reachable.size) }
   }
  
  
  // GraphFrames: HLL sketch riêng cho đúng từng hop, không tự cumulative.
   def gfHopSketch(g: GraphFrame): DataFrame = {
     val sketches = g.hyperANF.setNHops(3).setLgNomEntries(12)
       .setUseLocalCheckpoints(true).run()
     sketches.select(col("id"),
       hll_sketch_estimate(col("hop_3")).as("estimated_hop_3_size"))
   }
  
  
  // GraphX: toy driver walks + Spark ML Word2Vec; không native pipeline.
   def gxToyEmbedding(g: GX, spark: SparkSession): DataFrame = {
     import spark.implicits._
     require(g.vertices.count() <= 1000L, "Toy reference only")
     val neighbors = g.collectNeighborIds(EdgeDirection.Out).collect().toMap
     val walks = neighbors.keys.toSeq.sorted.flatMap { start =>
       (0 until 2).map { rep =>
         val random = new scala.util.Random(42L + start + rep)
         var current = start
         Vector.tabulate(10) { _ =>
           val token = current.toString
           val next = neighbors.getOrElse(current,Array.empty[Long])
           current = if (next.isEmpty || random.nextDouble() < 0.1) start
             else next(random.nextInt(next.length))
           token
         }
       }
     }
     val corpus = spark.sparkContext.parallelize(walks).toDF("tokens")
     new org.apache.spark.ml.feature.Word2Vec().setInputCol("tokens")
       .setOutputCol("vector").setVectorSize(16).setMinCount(0).setSeed(42L)
       .fit(corpus).getVectors
   }
  
  
  // GraphFrames: config random walk + model, có temporary batch I/O nếu gọi.
   def gfEmbedding(g: GraphFrame, freshTemporaryPrefix: String): DataFrame = {
     val walks = new org.graphframes.rw.RandomWalkWithRestart()
       .setRestartProbability(0.1).setTemporaryPrefix(freshTemporaryPrefix)
       .setNumWalksPerNode(2).setNumBatches(1).setBatchSize(10)
       .setUseEdgeDirection(true).setGlobalSeed(42L)
     g.randomWalksBasedEmbedding.setRandomWalks(walks)
       .setSequenceModel(Left(new org.apache.spark.ml.feature.Word2Vec()
         .setVectorSize(16).setMinCount(0).setSeed(42L)))
       .setAggregateNeighbors(false).setUseEdgeDirections(true).run()
   }
}


// ========================================================================
// code/11_Dung_do_thi_va_execution.scala
// Dựng đồ thị từ bảng chung và hiểu execution
// Teaching comparison only. Definitions are not invoked.
object Comparison11 {
  import org.apache.spark.SparkContext
  import org.apache.spark.rdd.RDD
  import org.apache.spark.sql.{DataFrame, SparkSession, Row}
  import org.apache.spark.sql.functions._
  import org.apache.spark.graphx.{Graph, Edge, EdgeDirection, VertexId, PartitionStrategy}
  import org.graphframes.GraphFrame
  type GX = Graph[(String, Int), Double]
  
  // Dùng chung: graph đồ chơi để hiểu code, không phải dữ liệu IBM AML.
  // Long ID ở cả hai phía; vertex 6 isolate. Các cạnh là unique directed pairs.
  def toyGraphs(spark: SparkSession): (GX, GraphFrame) = {
    import spark.implicits._
    val people = Seq((1L, "An", 34), (2L, "Binh", 29), (3L, "Chi", 41),
      (4L, "Dung", 26), (5L, "Em", 38), (6L, "Giang", 50))
    val links = Seq((1L,2L,12000.0), (2L,3L,13000.0), (3L,1L,14000.0),
      (1L,4L,8000.0), (4L,5L,15000.0), (2L,5L,16000.0))
    val vertices = spark.sparkContext.parallelize(people.map {
      case (id,name,age) => (id,(name,age)) })
    val edges = spark.sparkContext.parallelize(links.map {
      case (src,dst,amount) => Edge(src,dst,amount) })
    val gx = Graph(vertices, edges, ("unknown",0)) // GraphX
    val gf = GraphFrame(people.toDF("id","name","age"),
      links.toDF("src","dst","amount")) // GraphFrames
    (gx,gf)
  }
  
  
  // GraphX: đổi Row sang typed RDD rồi dựng cấu trúc graph.
  // Preconditions: id/src/dst Long nonnull; name String; age Int; amount Double.
  def gxFromTables(vertices: DataFrame, edges: DataFrame): GX = {
    val vs = vertices.select("id","name","age").rdd.map { r =>
      (r.getLong(0),(r.getString(1),r.getInt(2))) }
    val es = edges.select("src","dst","amount").rdd.map { r =>
      Edge(r.getLong(0),r.getLong(1),r.getDouble(2)) }
    Graph(vs,es,("unknown",0))
  }
  
  
  // GraphFrames: dùng các bảng trực tiếp; projection chọn cùng thuộc tính.
  // Cùng preconditions và input contract với phía GraphX.
  def gfFromTables(vertices: DataFrame, edges: DataFrame): GraphFrame =
    GraphFrame(vertices.select("id","name","age"),
      edges.select("src","dst","amount"))
  
  
  // GraphX: kiểm raw RDD, vì graph constructor có thể thêm default vertices.
  // Long IDs của RDD đã được kiểm nonnull/type trước khi chuyển từ Row.
  def gxValidateInput(vs: RDD[(VertexId,(String,Int))],
      es: RDD[Edge[Double]]): Unit = {
    val ids = vs.keys
    require(ids.count() == ids.distinct().count(), "Duplicate vertex ID")
    val endpoints = es.flatMap(e => Iterator(e.srcId,e.dstId)).distinct()
    require(endpoints.subtract(ids).isEmpty(), "Dangling endpoint")
  }
  
  
  // GraphFrames: constructor không tự gọi validate().
  // Kiểm type/null rõ ràng rồi gọi validation API của phiên bản đã chốt.
  def gfValidateInput(g: GraphFrame): Unit = {
    val idType = g.vertices.schema("id").dataType
    require(idType == org.apache.spark.sql.types.LongType)
    require(g.edges.schema("src").dataType == idType &&
      g.edges.schema("dst").dataType == idType)
    require(g.vertices.filter(col("id").isNull).isEmpty)
    require(g.edges.filter(col("src").isNull || col("dst").isNull).isEmpty)
    g.validate()
  }
  
  
  // GraphX: fromEdges suy vertices, gán Unit làm thuộc tính mặc định.
  def gxOnlyEdges(edges: DataFrame): Graph[Unit,Double] = {
    val es = edges.select("src","dst","amount").rdd.map(r =>
      Edge(r.getLong(0),r.getLong(1),r.getDouble(2)))
    Graph.fromEdges(es, ())
  }
  
  
  // GraphFrames: fromEdges suy union(src,dst).distinct() thành id.
  // v0.12.3 persist vertices; caller cần unpersist khi dùng xong.
  def gfOnlyEdges(edges: DataFrame): GraphFrame =
    GraphFrame.fromEdges(edges.select("src","dst","amount"))
  
  
  // GraphX: không groupEdges nếu mỗi hàng là một giao dịch riêng.
  def gxTransactions(sc: SparkContext): GX = {
    val vs = sc.parallelize(Seq((1L,("A",30)),(2L,("B",30)),
      (3L,("C",30)),(4L,("Isolate",30))))
    val es = sc.parallelize(Seq(Edge(1L,2L,10.0),Edge(1L,2L,20.0),
      Edge(2L,2L,5.0),Edge(2L,3L,7.0)))
    Graph(vs,es,("unknown",0))
  }
  
  
  // GraphFrames: giữ edge rows, không distinct theo src/dst.
  def gfTransactions(spark: SparkSession): GraphFrame = {
    import spark.implicits._
    val vs = Seq((1L,"A",30),(2L,"B",30),(3L,"C",30),
      (4L,"Isolate",30)).toDF("id","name","age")
    val es = Seq((1L,2L,10.0),(1L,2L,20.0),(2L,2L,5.0),
      (2L,3L,7.0)).toDF("src","dst","amount")
    GraphFrame(vs,es)
  }
  
  
  // GraphX: tạo message pipeline, in lineage rồi action sum.
  def gxConsumeIncoming(g: GX): Double = {
    val incoming = g.aggregateMessages[Double](
      ctx => ctx.sendToDst(ctx.attr), _ + _,
      new org.apache.spark.graphx.TripletFields(false,false,true))
    println(incoming.toDebugString)
    incoming.map { case (_,amount) => amount }.sum()
  }
  
  
  // GraphFrames: logical expressions -> physical plan -> action.
  def gfConsumeIncoming(g: GraphFrame): Double = {
    import org.graphframes.lib.{AggregateMessages => AM}
    val incoming = g.aggregateMessages
      .sendToDst(AM.edge("amount"))
      .agg(sum(AM.msg).as("incoming_amount"))
    incoming.explain("formatted")
    incoming.agg(coalesce(sum("incoming_amount"),lit(0.0)).as("total"))
      .first().getDouble(0)
  }
}

