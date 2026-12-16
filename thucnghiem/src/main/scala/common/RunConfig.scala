package common

import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession

final case class RunConfig(
    dataDir: String = "C:/Users/ADMIN/Draft-for-BigData/data/processed",
    derivedDir: String = "data/derived",
    resultsDir: String = "results",
    master: String = "local[2]",
    partitions: Int = 4) {
  def spark(app: String): SparkSession = {
    val builder = SparkSession.builder().appName(app).master(master)
      .config("spark.sql.shuffle.partitions", partitions.toString)
      .config("spark.default.parallelism", partitions.toString)
      .config("spark.sql.adaptive.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.ui.enabled", "false")
      .config("spark.ui.showConsoleProgress", "false")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
    if (System.getProperty("os.name").startsWith("Windows")) {
      require(master.startsWith("local["), "Windows NIO adapter is supported only in local mode")
      builder.config("spark.hadoop.fs.file.impl", classOf[WindowsLocalFileSystem].getName)
        .config("spark.hadoop.fs.file.impl.disable.cache", "true")
    }
    val s = builder.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    s
  }
  def derived(name: String): String = RunConfig.outputPath(derivedDir).resolve(name).toString
}

object RunConfig {
  def parse(args: Array[String]): RunConfig = {
    require(args.length % 2 == 0, "Expected --option value pairs")
    args.grouped(2).foldLeft(RunConfig()) { (c, pair) => pair(0) match {
      case "--data-dir" => c.copy(dataDir = pair(1))
      case "--derived-dir" => c.copy(derivedDir = pair(1))
      case "--results-dir" => c.copy(resultsDir = pair(1))
      case "--master" => c.copy(master = pair(1))
      case "--partitions" =>
        val n = pair(1).toInt
        require(n > 0, "partitions must be positive")
        c.copy(partitions = n)
      case other => throw new IllegalArgumentException(s"Unknown option: $other")
    }}
  }

  // All writes stay inside this workspace, including when a parent is a symlink.
  def outputPath(value: String): Path = {
    val root = Paths.get("").toRealPath()
    val path = Paths.get(value).toAbsolutePath.normalize()
    require(path.startsWith(root) && path != root, s"Output must be below $root: $path")
    var ancestor = path
    while (!Files.exists(ancestor)) ancestor = ancestor.getParent
    require(ancestor.toRealPath().startsWith(root), s"Output escapes workspace: $path")
    val protectedInput = Paths.get("C:/Users/ADMIN/Draft-for-BigData").toAbsolutePath.normalize()
    require(!path.startsWith(protectedInput), "Team repository is read-only")
    path
  }
}

final class AuditReport(config: RunConfig, spark: SparkSession, name: String) {
  private val values = new java.util.LinkedHashMap[String, Object]()
  put("status", "RUNNING")
  put("started_at_utc", Instant.now().toString)
  put("run_kind", "correctness_only_not_benchmark")
  put("spark_version", spark.version)
  put("scala_version", scala.util.Properties.versionNumberString)
  put("java_version", System.getProperty("java.version"))
  put("graphframes_version", "0.12.3 (build.sbt)")
  put("master", spark.sparkContext.master)
  put("shuffle_partitions", spark.conf.get("spark.sql.shuffle.partitions"))
  put("default_parallelism", spark.sparkContext.defaultParallelism)
  put("aqe", spark.conf.get("spark.sql.adaptive.enabled"))
  put("session_timezone", spark.conf.get("spark.sql.session.timeZone"))
  put("jvm_max_heap_bytes", Runtime.getRuntime.maxMemory())
  put("local_filesystem", spark.sparkContext.hadoopConfiguration.get("fs.file.impl"))
  put("data_dir", Paths.get(config.dataDir).toAbsolutePath.normalize().toString)
  put("derived_dir", RunConfig.outputPath(config.derivedDir).toString)
  def put(key: String, value: Any): Unit = {
    values.put(key, value.asInstanceOf[Object])
    println(s"CHECK $key=$value")
  }
  def run(body: => Unit): Unit = {
    try { body; put("status", "PASS") }
    catch { case e: Exception => put("status", "FAIL"); put("error", e.toString); throw e }
    finally {
      put("finished_at_utc", Instant.now().toString)
      val dir = RunConfig.outputPath(config.resultsDir)
      Files.createDirectories(dir)
      val file = dir.resolve(s"${name}_${System.currentTimeMillis()}.json")
      new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(file.toFile, values)
      println(s"REPORT $file")
    }
  }
}
