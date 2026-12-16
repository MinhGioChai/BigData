package common

import org.apache.spark.graphx.{Edge, Graph}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{LongType, StringType}
import org.graphframes.GraphFrame
import scala.reflect.ClassTag

sealed trait EdgeKind { def file: String }
object EdgeKind {
  case object Transfers extends EdgeKind { val file = "edges.parquet" }
  case object Aggregated extends EdgeKind { val file = "edges_agg.parquet" }
  val all: Seq[EdgeKind] = Seq(Transfers, Aggregated)
}

/** Both adapters consume these exact same numeric tables, preserving all vertices. */
final case class SharedGraph(vertices: DataFrame, edges: DataFrame, kind: EdgeKind) {
  def graphFrame: GraphFrame = GraphFrame(vertices, edges)

  // Minimal unweighted projection for structural algorithms, without dropping parallel edges.
  def graphX: Graph[String, Int] = {
    val v = vertices.select("id", "account_id").rdd.map(r => (r.getLong(0), r.getString(1)))
    val e = edges.select("src", "dst").rdd.map(r => Edge(r.getLong(0), r.getLong(1), 1))
    Graph(v, e, "")
  }

  // Attribute-preserving option for motifs and later weighted experiments.
  // The caller receives the complete row, including amount/timestamps/labels.
  def graphXWithAttributes[A: ClassTag](attribute: Row => A): Graph[String, A] = {
    val v = vertices.select("id", "account_id").rdd.map(r => (r.getLong(0), r.getString(1)))
    val srcIndex = edges.schema.fieldIndex("src")
    val dstIndex = edges.schema.fieldIndex("dst")
    val e = edges.rdd.map(r => Edge(r.getLong(srcIndex), r.getLong(dstIndex), attribute(r)))
    Graph(v, e, "")
  }
}

object GraphLoader {
  import IdMapping.{requireEmpty, assertSame}

  def numericVertices(source: DataFrame, mapping: DataFrame): DataFrame = {
    val v = source.withColumnRenamed("id", "account_id")
      .join(mapping, Seq("account_id"), "left")
    v.select((Seq(col("vertex_id").as("id"), col("account_id")) ++
      source.columns.filterNot(_ == "id").map(col)).toIndexedSeq: _*)
  }

  def numericEdges(source: DataFrame, mapping: DataFrame): DataFrame = {
    require(source.schema("src").dataType == StringType && source.schema("dst").dataType == StringType)
    val srcMap = mapping.select(col("account_id").as("src"), col("vertex_id").as("numeric_src"))
    val dstMap = mapping.select(col("account_id").as("dst"), col("vertex_id").as("numeric_dst"))
    val joined = source.join(srcMap, Seq("src"), "left").join(dstMap, Seq("dst"), "left")
    joined.select(source.columns.map {
      case "src" => col("numeric_src").as("src")
      case "dst" => col("numeric_dst").as("dst")
      case name => col(name)
    }.toIndexedSeq: _*)
  }

  def validateNumeric(vertices: DataFrame, edges: DataFrame): Unit = {
    require(vertices.schema("id").dataType == LongType, "Numeric vertices.id must be Long")
    requireEmpty(vertices.filter(col("id").isNull || col("account_id").isNull), "Null numeric vertex")
    for (key <- Seq("id", "account_id"))
      requireEmpty(vertices.groupBy(key).count().filter(col("count") =!= 1L), s"Duplicate numeric vertex $key")
    for (endpoint <- Seq("src", "dst")) {
      require(edges.schema(endpoint).dataType == LongType, s"$endpoint must be Long")
      val endpoints = edges.select(col(endpoint).as("id"))
      requireEmpty(endpoints.join(vertices.select("id"), Seq("id"), "left_anti"),
        s"Dangling/null $endpoint endpoint")
    }
  }

  def verifyVertices(source: DataFrame, numeric: DataFrame, mapping: DataFrame): Unit = {
    val restored = numeric.select(source.columns.map {
      case "id" => col("account_id").as("id")
      case c => col(c)
    }.toIndexedSeq: _*)
    assertSame(source, restored, "Vertex roundtrip including attributes")
    assertSame(mapping, numeric.select(col("account_id"), col("id").as("vertex_id")), "Numeric vertex mapping")
  }

  /** Exact multiset comparison: includes every attribute and duplicate multiplicity. */
  def verifyEdges(source: DataFrame, numeric: DataFrame, mapping: DataFrame): Unit = {
    val srcMap = mapping.select(col("vertex_id").as("src"), col("account_id").as("original_src"))
    val dstMap = mapping.select(col("vertex_id").as("dst"), col("account_id").as("original_dst"))
    val restored = numeric.join(srcMap, Seq("src"), "left").join(dstMap, Seq("dst"), "left")
      .select(source.columns.map {
        case "src" => col("original_src").as("src")
        case "dst" => col("original_dst").as("dst")
        case c => col(c)
      }.toIndexedSeq: _*)
    assertSame(source, restored, "Edge roundtrip including attributes and multiplicity")
  }

  def load(spark: SparkSession, config: RunConfig, kind: EdgeKind): SharedGraph = {
    GraphProvenance.verify(config)
    val v = spark.read.parquet(config.derived("vertices.parquet"))
    val e = spark.read.parquet(config.derived(kind.file))
    validateNumeric(v, e) // GraphX otherwise silently creates vertices for dangling endpoints.
    SharedGraph(v, e, kind)
  }
}
