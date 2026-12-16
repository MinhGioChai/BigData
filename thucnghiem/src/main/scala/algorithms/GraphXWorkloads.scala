package algorithms

import common.SharedGraph
import org.apache.spark.sql.functions._

object GraphXWorkloads {
  // API-BEGIN degree
  def degree(input: SharedGraph, metric: String): WorkloadOutput = {
    val spark = input.vertices.sparkSession
    import spark.implicits._
    val graph = input.graphX
    val values = metric match {
      case "in_degree" => graph.inDegrees
      case "out_degree" => graph.outDegrees
      case "degree" => graph.degrees
    }
    val table = values.map { case (id, d) => (id, d.toLong) }.toDF("id", metric)
    WorkloadOutput(WorkloadOutput.degree(input.vertices, table, metric), release = () => { graph.unpersist(true); () })
  }
  // API-END degree

  // API-BEGIN pagerank
  def pageRank(input: SharedGraph, iterations: Int, reset: Double): WorkloadOutput = {
    val spark = input.vertices.sparkSession
    import spark.implicits._
    val graph = input.graphX
    val result = graph.staticPageRank(iterations, reset)
    val vertices = result.vertices.map { case (id, rank) => (id, rank) }.toDF("vertex_id", "pagerank")
    val edges = result.edges.map(e => (e.srcId, e.dstId, e.attr)).toDF("src", "dst", "weight")
    WorkloadOutput(vertices, Seq(edges), () => { result.unpersist(true); graph.unpersist(true); () })
  }
  // API-END pagerank

  // API-BEGIN cc
  def connectedComponents(input: SharedGraph): WorkloadOutput = {
    val spark = input.vertices.sparkSession
    import spark.implicits._
    val graph = input.graphX
    val result = graph.connectedComponents()
    val table = result.vertices.toDF("vertex_id", "component")
    WorkloadOutput(table, release = () => { result.unpersist(true); graph.unpersist(true); () })
  }
  // API-END cc

  // API-BEGIN motif
  def motif(input: SharedGraph, threshold: Double): WorkloadOutput = {
    val spark = input.vertices.sparkSession
    import spark.implicits._
    val graph = input.graphXWithAttributes[Double](r => r.getAs[Double]("amount"))
    val edges = graph.edges.filter(e => e.attr > threshold && e.srcId != e.dstId)
    val incoming = edges.map(e => (e.dstId, e.srcId))
    val outgoing = edges.map(e => (e.srcId, e.dstId))
    val paths = incoming.join(outgoing).map { case (b, (a, c)) => (a, b, c) }
      .filter { case (a, b, c) => a < b && a < c && b != c }
    val closing = edges.map(e => ((e.srcId, e.dstId), 1L))
    val closed = paths.map { case (a, b, c) => ((c, a), (a, b, c)) }.join(closing)
    val cycles = closed.map { case (_, (cycle, _)) => (cycle, 1L) }.reduceByKey(_ + _)
      .map { case ((a, b, c), count) => (a, b, c, count) }.toDF("a", "b", "c", "transaction_triplets")
    WorkloadOutput(cycles, release = () => { graph.unpersist(true); () })
  }
  // API-END motif

  // API-BEGIN lpa
  def labelPropagation(input: SharedGraph, iterations: Int): WorkloadOutput = {
    val spark = input.vertices.sparkSession
    import spark.implicits._
    val graph = input.graphX
    val result = org.apache.spark.graphx.lib.LabelPropagation.run(graph, iterations)
    WorkloadOutput(result.vertices.toDF("vertex_id", "label"), release = () => {
      result.unpersist(true); graph.unpersist(true); ()
    })
  }
  // API-END lpa
}
