package evaluation

import java.lang.management.ManagementFactory
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.util.concurrent.{Executors, TimeUnit}
import algorithms.{GraphFramesWorkloads => GF, GraphXWorkloads => GX, WorkloadOutput}
import common._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

final case class StudyOptions(config: RunConfig = RunConfig(), scales: Seq[Int] = Seq(10, 25, 50, 75, 100),
    tasks: Seq[String] = Seq("in_degree", "out_degree", "degree", "pagerank", "cc", "motif"),
    repetitions: Int = 3, warmups: Int = 1, seed: Long = 20261022L, timeoutSeconds: Int = 300,
    functional: Boolean = false, out: String = s"results/study_${System.currentTimeMillis()}")

object StudyOptions {
  def parse(args: Array[String]): StudyOptions = {
    require(args.length % 2 == 0, "Use --option value pairs")
    val baseKeys = Set("--data-dir", "--derived-dir", "--results-dir", "--master", "--partitions")
    val base = args.grouped(2).filter(p => baseKeys(p(0))).flatten.toArray
    val initial = StudyOptions(config = RunConfig.parse(base))
    val options = args.grouped(2).filterNot(p => baseKeys(p(0))).foldLeft(initial) { (o, p) => p(0) match {
      case "--scales" => o.copy(scales = p(1).split(",").map(_.toInt).toSeq)
      case "--tasks" => o.copy(tasks = p(1).split(",").toSeq)
      case "--repetitions" => o.copy(repetitions = p(1).toInt)
      case "--warmups" => o.copy(warmups = p(1).toInt)
      case "--seed" => o.copy(seed = p(1).toLong)
      case "--timeout-seconds" => o.copy(timeoutSeconds = p(1).toInt)
      case "--functional" => o.copy(functional = p(1).toBoolean)
      case "--out" => o.copy(out = p(1))
      case key => throw new IllegalArgumentException(s"Unknown option $key")
    }}
    require(options.scales.nonEmpty && options.scales == options.scales.distinct.sorted && options.scales.forall(n => n > 0 && n <= 100))
    require(options.tasks.nonEmpty && options.tasks.forall(Set("degree", "in_degree", "out_degree", "pagerank", "cc", "motif", "lpa")))
    require(options.warmups >= 1 && options.repetitions >= 3 && options.timeoutSeconds > 0)
    options
  }
}

object BenchmarkStudy {
  private def gcMillis: Long = ManagementFactory.getGarbageCollectorMXBeans.asScala.map(_.getCollectionTime).filter(_ >= 0).sum
  private def backend(task: String, framework: String): String = (task, framework) match {
    case (_, "GraphX") => "Spark_GraphX_4.2.0"
    case ("pagerank" | "lpa", _) => "GraphFrames_bundled_GraphX_0.12.3"
    case ("cc", _) => "GraphFrames_two_phase_local_checkpoints_interval_2_broadcast_1000000"
    case _ => "GraphFrames_DataFrame"
  }
  def algorithm(task: String, framework: String, input: SharedGraph): WorkloadOutput = (task, framework) match {
    case ("pagerank", "GraphX") => GX.pageRank(input, 10, 0.15)
    case ("pagerank", _) => GF.pageRank(input, 10, 0.15)
    case ("cc", "GraphX") => GX.connectedComponents(input)
    case ("cc", _) => GF.connectedComponents(input)
    case ("motif", "GraphX") => GX.motif(input, 10000.0)
    case ("motif", _) => GF.motif(input, 10000.0)
    case ("lpa", "GraphX") => GX.labelPropagation(input, 5)
    case ("lpa", _) => GF.labelPropagation(input, 5)
    case (metric, "GraphX") => GX.degree(input, metric)
    case (metric, _) => GF.degree(input, metric)
  }

  private def check(task: String, gx: DataFrame, gf: DataFrame, input: SharedGraph): Map[String, Any] = task match {
    case "pagerank" => AlgorithmChecks.pageRank(gx, gf, input.vertices)
    case "cc" => AlgorithmChecks.components(gx, gf, input.vertices, input.edges)
    case "motif" => AlgorithmChecks.motif(gx, gf)
    case "lpa" =>
      AlgorithmChecks.vertexCoverage(gx, input.vertices); AlgorithmChecks.vertexCoverage(gf, input.vertices)
      val a = AlgorithmChecks.canonicalComponents(gx, "label")
      val b = AlgorithmChecks.canonicalComponents(gf, "label")
      Map("status" -> "PASS", "interpretation" -> "LPA heuristic; equality is reported, not required",
        "graphx_communities" -> gx.select("label").distinct().count(),
        "graphframes_communities" -> gf.select("label").distinct().count(),
        "canonical_membership_difference_rows" -> DegreeChecks.differences(a, b))
    case metric => AlgorithmChecks.degree(gx, gf, input.vertices, input.edges, metric)
  }

  def main(args: Array[String]): Unit = {
    val options = StudyOptions.parse(args)
    val config = options.config
    val root = RunConfig.outputPath(options.out)
    require(!Files.exists(root), s"Choose a fresh output directory: $root")
    Files.createDirectories(root)
    val spark = config.spark("AML reproducible API scalability study")
    val start = Instant.now().toString
    val raw = root.resolve("raw_trials.csv")
    ResearchIO.csvRow(raw, Seq("scale_percent", "task", "framework", "backend", "phase", "repetition", "order_position",
      "vertices", "edges", "input_edge_partitions", "elapsed_seconds", "driver_gc_ms", "status", "checksum", "error"))
    val sizes = root.resolve("graph_sizes.csv")
    ResearchIO.csvRow(sizes, Seq("scale_percent", "input_kind", "vertices", "edges", "incident_vertices", "eligible_edges_over_10000", "edge_partitions"))
    val codeHashes = Files.walk(Paths.get("src/main/scala"))
    val code = try codeHashes.iterator().asScala.filter(p => Files.isRegularFile(p) && p.toString.endsWith(".scala"))
      .map(p => p.toString -> GraphProvenance.fingerprint(p)).toMap finally codeHashes.close()
    var runFailed = false
    var finalStatus = "RUNNING"
    val environment = Map[String, Any]("started_at_utc" -> start, "spark" -> spark.version,
      "scala" -> scala.util.Properties.versionNumberString, "java" -> System.getProperty("java.version"),
      "graphframes" -> "0.12.3", "graphframes_graphx" -> "0.12.3 (separate namespace from Spark GraphX)",
      "os" -> System.getProperty("os.name"), "os_version" -> System.getProperty("os.version"),
      "logical_processors_visible" -> Runtime.getRuntime.availableProcessors(), "master" -> spark.sparkContext.master,
      "max_heap_bytes" -> Runtime.getRuntime.maxMemory(), "partitions" -> config.partitions,
      "aqe" -> spark.conf.get("spark.sql.adaptive.enabled"), "timezone" -> spark.conf.get("spark.sql.session.timeZone"),
      "filesystem" -> spark.sparkContext.hadoopConfiguration.get("fs.file.impl"),
      "scales_percent" -> options.scales, "tasks" -> options.tasks, "seed" -> options.seed,
      "warmups_per_framework_workload_scale" -> options.warmups,
      "timed_repetitions_per_framework_workload_scale" -> options.repetitions,
      "timeout_seconds_per_trial" -> options.timeoutSeconds, "functional_only" -> options.functional,
      "vertex_policy" -> "all 422734 original vertices retained at every scale",
      "sampling" -> "nested pmod(xxhash64(seed, full transfer row),1000000)<scale*10000; aggregate pairs use seed,src,dst independently",
      "timing_scope" -> "warm canonical cached DataFrames -> fresh framework representation -> built-in/custom algorithm -> normalized persisted output and checksums; PageRank also weighted edges; startup/read/hash/sampling/audit/export/cleanup excluded",
      "source_code_sha256" -> code,
      "pagerank" -> Map("iterations" -> 10, "reset_probability" -> 0.15, "weighted" -> false, "rank_sum_normalized_to" -> "vertex count"),
      "motif" -> "3 distinct vertices, all 3 transfer amounts strictly >10000 USD; rotations merged, reverse orientations retained; transaction multiplicity retained",
      "lpa_iterations" -> 5)
    def metadata(): Unit = ResearchIO.json(root.resolve("run_metadata.json"), environment ++ Map("status" -> finalStatus,
      "updated_at_utc" -> Instant.now().toString))
    metadata()
    var vertices: DataFrame = null
    var transfers: DataFrame = null
    var aggregate: DataFrame = null
    try {
      GraphProvenance.verify(config)
      ResearchIO.json(root.resolve("input_fingerprints.json"), GraphProvenance.snapshot(config))
      vertices = spark.read.parquet(config.derived("vertices.parquet")).select("id", "account_id")
        .repartition(config.partitions).persist(StorageLevel.MEMORY_AND_DISK)
      val nv = vertices.count()
      val fullTx = spark.read.parquet(config.derived("edges.parquet"))
      transfers = fullTx.withColumn("_bucket", pmod(xxhash64(lit(options.seed), struct(fullTx.columns.sorted.map(col).toIndexedSeq: _*)), lit(1000000L)))
        .select("src", "dst", "amount", "timestamp", "is_laundering", "_bucket").persist(StorageLevel.MEMORY_AND_DISK)
      aggregate = spark.read.parquet(config.derived("edges_agg.parquet")).select("src", "dst")
        .withColumn("_bucket", pmod(xxhash64(lit(options.seed), col("src"), col("dst")), lit(1000000L)))
        .persist(StorageLevel.MEMORY_AND_DISK)
      transfers.count(); aggregate.count()
      var previousTx = 0L
      var previousAgg = 0L
      for (scale <- options.scales) {
        val tx = transfers.filter(col("_bucket") < scale.toLong * 10000L).drop("_bucket")
          .repartition(config.partitions).persist(StorageLevel.MEMORY_AND_DISK)
        val agg = aggregate.filter(col("_bucket") < scale.toLong * 10000L).drop("_bucket")
          .repartition(config.partitions).persist(StorageLevel.MEMORY_AND_DISK)
        try {
          val ntx = tx.count(); val nagg = agg.count()
          require(ntx >= previousTx && nagg >= previousAgg, "Samples must be nested")
          previousTx = ntx; previousAgg = nagg
          for ((name, edges) <- Seq("transfers" -> tx, "aggregate_pairs" -> agg)) {
            val incident = edges.select(col("src").as("id")).union(edges.select(col("dst").as("id"))).distinct().count()
            val eligible = if (name == "transfers") edges.filter(col("amount") > 10000.0).count() else -1L
            ResearchIO.csvRow(sizes, Seq(scale, name, nv, edges.count(), incident, eligible, edges.rdd.getNumPartitions))
          }
          println(s"STUDY scale=$scale vertices=$nv transfers=$ntx aggregate_pairs=$nagg")
          for ((task, taskIndex) <- options.tasks.zipWithIndex) {
            val input = if (Set("pagerank", "cc", "lpa")(task)) SharedGraph(vertices, agg, EdgeKind.Aggregated)
              else SharedGraph(vertices, tx, EdgeKind.Transfers)
            val ne = input.edges.count()
            val partitions = input.edges.rdd.getNumPartitions
            val taskDir = root.resolve(s"scale_$scale/$task")
            Files.createDirectories(taskDir)
            var taskFailed = false
            val repetitions = if (options.functional) 1 else options.repetitions
            for (iteration <- -options.warmups until repetitions) {
              val phase = if (iteration < 0) "warmup" else if (options.functional) "functional" else "timed"
              val order = if ((iteration + options.warmups + taskIndex + options.scales.indexOf(scale)) % 2 == 0)
                Seq("GraphX", "GraphFrames") else Seq("GraphFrames", "GraphX")
              for ((framework, position) <- order.zipWithIndex) {
                val baselineRDDs = spark.sparkContext.getPersistentRDDs.keySet
                var output: WorkloadOutput = null
                val group = s"$scale-$task-$framework-$phase-$iteration"
                spark.sparkContext.setJobGroup(group, group, interruptOnCancel = true)
                val deadline = Executors.newSingleThreadScheduledExecutor()
                val timedOut = new java.util.concurrent.atomic.AtomicBoolean(false)
                val timer = deadline.schedule(new Runnable { override def run(): Unit = {
                  timedOut.set(true); spark.sparkContext.cancelJobGroup(group)
                }}, options.timeoutSeconds, TimeUnit.SECONDS)
                val gcStart = gcMillis
                val begin = System.nanoTime()
                try {
                  output = algorithm(task, framework, input)
                  output.table.persist(StorageLevel.MEMORY_AND_DISK)
                  val checksum = ResearchIO.checksum(output.table) + output.extra.map { extra =>
                    extra.persist(StorageLevel.MEMORY_AND_DISK); ResearchIO.checksum(extra)
                  }.mkString(";", ";", "")
                  val seconds = (System.nanoTime() - begin) / 1e9
                  timer.cancel(false)
                  require(!timedOut.get(), "Trial timed out")
                  ResearchIO.csvRow(raw, Seq(scale, task, framework, backend(task, framework), phase, iteration, position,
                    nv, ne, partitions, seconds, gcMillis - gcStart, "PASS", checksum, ""))
                  println(f"TRIAL scale=$scale task=$task framework=$framework phase=$phase rep=$iteration seconds=$seconds%.4f PASS")
                  if (iteration == repetitions - 1) {
                    output.table.write.mode("errorifexists").parquet(taskDir.resolve(s"$framework.parquet").toString)
                    Files.writeString(taskDir.resolve(s"${framework}_plan.txt"), output.table.queryExecution.executedPlan.toString())
                  }
                } catch {
                  case NonFatal(error) =>
                    timer.cancel(false)
                    val status = if (timedOut.get()) "TIMEOUT" else "FAIL"
                    ResearchIO.csvRow(raw, Seq(scale, task, framework, backend(task, framework), phase, iteration, position,
                      nv, ne, partitions, (System.nanoTime() - begin) / 1e9, gcMillis - gcStart, status, "", error.toString))
                    println(s"TRIAL $group $status ${error.toString}")
                    taskFailed = true; runFailed = true
                  case error: OutOfMemoryError =>
                    ResearchIO.csvRow(raw, Seq(scale, task, framework, backend(task, framework), phase, iteration, position,
                      nv, ne, partitions, (System.nanoTime() - begin) / 1e9, gcMillis - gcStart, "OOM", "", error.toString))
                    throw error
                } finally {
                  timer.cancel(false); deadline.shutdownNow()
                  if (output != null) output.close()
                  spark.sparkContext.getPersistentRDDs.filterNot(x => baselineRDDs(x._1)).values.foreach(_.unpersist(true))
                  spark.sparkContext.clearJobGroup()
                }
              }
            }
            if (!taskFailed) {
              try {
                val gx = spark.read.parquet(taskDir.resolve("GraphX.parquet").toString)
                val gf = spark.read.parquet(taskDir.resolve("GraphFrames.parquet").toString)
                val checks = check(task, gx, gf, input)
                ResearchIO.json(taskDir.resolve("correctness.json"), checks ++ Map("task" -> task, "scale_percent" -> scale,
                  "vertices" -> nv, "edges" -> ne, "graphframes_backend" -> backend(task, "GraphFrames")))
                println(s"CORRECTNESS scale=$scale task=$task PASS $checks")
                if (scale == 100) StudyExports.export(task, gx, input, taskDir, config, spark)
              } catch { case NonFatal(e) =>
                runFailed = true
                ResearchIO.json(taskDir.resolve("correctness.json"), Map("status" -> "FAIL", "error" -> e.toString))
                println(s"CORRECTNESS scale=$scale task=$task FAIL $e")
              }
            } else ResearchIO.json(taskDir.resolve("correctness.json"), Map("status" -> "UNVERIFIED_FAILED_TRIALS"))
          }
        } finally { tx.unpersist(true); agg.unpersist(true) }
      }
      finalStatus = if (runFailed) "COMPLETED_WITH_FAILURES" else "PASS"
    } catch { case error: Throwable => finalStatus = "ABORTED"; throw error }
    finally {
      metadata()
      Seq(vertices, transfers, aggregate).filter(_ != null).foreach(_.unpersist(true))
      spark.stop()
      println(s"STUDY_FINISHED status=$finalStatus path=$root")
    }
    require(!runFailed, "Study has failed trials/checks; inspect raw_trials.csv and correctness.json")
  }
}
