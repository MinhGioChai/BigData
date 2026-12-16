package algorithms

import common.SharedGraph
import org.apache.spark.sql.functions._
import org.graphframes.GraphFrame

object GraphFramesWorkloads {
  // API-BEGIN degree
  def degree(input: SharedGraph, metric: String): WorkloadOutput = {
    val graph = input.graphFrame
    val table = metric match {
      case "in_degree" => graph.inDegrees.withColumnRenamed("inDegree", metric)
      case "out_degree" => graph.outDegrees.withColumnRenamed("outDegree", metric)
      case "degree" => graph.degrees
    }
    WorkloadOutput(WorkloadOutput.degree(input.vertices, table, metric))
  }
  // API-END degree

  // API-BEGIN pagerank
  def pageRank(input: SharedGraph, iterations: Int, reset: Double): WorkloadOutput = {
    val graph = input.graphFrame
    val result = graph.pageRank.maxIter(iterations).resetProbability(reset).run()
    val vertices = result.vertices.select(col("id").as("vertex_id"), col("pagerank"))
    val edges = result.edges.select("src", "dst", "weight")
    WorkloadOutput(vertices, Seq(edges), () => { result.unpersist(true); () })
  }
  // API-END pagerank

  // API-BEGIN cc
  def connectedComponents(input: SharedGraph, backend: String = "two_phase"): WorkloadOutput = {
    val graph = input.graphFrame
    val algorithm = graph.connectedComponents.setAlgorithm(backend)
    algorithm.setUseLocalCheckpoints(true)
    algorithm.setCheckpointInterval(2)
    algorithm.setBroadcastThreshold(1000000)
    val result = algorithm.run()
    WorkloadOutput(result.select(col("id").as("vertex_id"), col("component")),
      release = () => { result.unpersist(true); () })
  }
  // API-END cc

  // API-BEGIN motif
  def motif(input: SharedGraph, threshold: Double): WorkloadOutput = {
    val graph = GraphFrame(input.vertices,
      input.edges.filter(col("amount") > threshold && col("src") =!= col("dst")))
    val matches = graph.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
      .filter("a.id < b.id AND a.id < c.id AND b.id != c.id")
    val cycles = matches.select(col("a.id").as("a"), col("b.id").as("b"), col("c.id").as("c"))
      .groupBy("a", "b", "c").agg(count(lit(1)).as("transaction_triplets"))
    WorkloadOutput(cycles)
  }
  // API-END motif

  // API-BEGIN lpa
  def labelPropagation(input: SharedGraph, iterations: Int): WorkloadOutput = {
    val graph = input.graphFrame
    val algorithm = graph.labelPropagation
    algorithm.setAlgorithm("graphx")
    algorithm.maxIter(iterations)
    val result = algorithm.run()
    WorkloadOutput(result.select(col("id").as("vertex_id"), col("label")),
      release = () => { result.unpersist(true); () })
  }
  // API-END lpa
}
