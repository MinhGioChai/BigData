package common

import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.security.MessageDigest
import com.fasterxml.jackson.databind.ObjectMapper
import scala.jdk.CollectionConverters._

/** Bind a successful roundtrip audit to the exact input and derived Parquet bytes. */
object GraphProvenance {
  private val sourceNames = Seq("vertices.parquet", "edges.parquet", "edges_agg.parquet", "preprocess_summary.json")
  private val derivedNames = Seq("id_mapping", "vertices.parquet", "edges.parquet", "edges_agg.parquet")

  def fingerprint(path: Path): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val files = if (Files.isRegularFile(path)) Seq(path) else {
      val stream = Files.walk(path)
      try stream.iterator().asScala.filter(p => Files.isRegularFile(p) && p.toString.endsWith(".parquet"))
        .toVector.sortBy(p => path.relativize(p).toString.replace('\\', '/'))
      finally stream.close()
    }
    require(files.nonEmpty, s"No data files: $path")
    val buffer = new Array[Byte](1024 * 1024)
    files.foreach { file =>
      if (Files.isDirectory(path)) {
        val name = path.relativize(file).toString.replace('\\', '/').getBytes(java.nio.charset.StandardCharsets.UTF_8)
        digest.update(java.nio.ByteBuffer.allocate(4).putInt(name.length).array())
        digest.update(name)
        digest.update(java.nio.ByteBuffer.allocate(8).putLong(Files.size(file)).array())
      }
      val in = Files.newInputStream(file)
      try {
        var n = in.read(buffer)
        while (n != -1) { digest.update(buffer, 0, n); n = in.read(buffer) }
      } finally in.close()
    }
    digest.digest().map(b => f"${b & 0xff}%02x").mkString
  }

  private def paths(config: RunConfig): Seq[(String, Path)] =
    sourceNames.map(n => s"source.$n" -> Paths.get(config.dataDir, n)) ++
      derivedNames.map(n => s"derived.$n" -> Paths.get(config.derived(n)))

  def snapshot(config: RunConfig): Map[String, String] =
    paths(config).map { case (key, path) => key -> fingerprint(path) }.toMap

  def writeValidated(config: RunConfig, expected: Map[String, String]): Unit = {
    require(snapshot(config) == expected, "Source/derived files changed during roundtrip validation")
    val values = new java.util.TreeMap[String, String]()
    expected.foreach { case (key, value) => values.put(key, value) }
    values.put("status", "PASS")
    values.put("format_version", "1")
    val path = Paths.get(config.derived("graph_manifest.json"))
    val temp = Files.createTempFile(path.getParent, "manifest-", ".json")
    new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(temp.toFile, values)
    Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING)
  }

  def verify(config: RunConfig): Unit = {
    val file = Paths.get(config.derived("graph_manifest.json"))
    require(Files.exists(file), "Run evaluation.PrepareGraph to create a validated graph manifest first")
    val manifest = new ObjectMapper().readTree(file.toFile)
    require(manifest.path("status").asText() == "PASS" && manifest.path("format_version").asText() == "1")
    snapshot(config).foreach { case (key, actual) =>
      require(manifest.path(key).asText() == actual, s"Stale/changed graph input: $key; rerun PrepareGraph")
    }
  }
}
