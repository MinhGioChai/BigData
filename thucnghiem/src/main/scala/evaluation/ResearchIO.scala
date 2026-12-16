package evaluation

import java.nio.file.{Files, Path, StandardOpenOption}
import com.fasterxml.jackson.databind.ObjectMapper
import scala.jdk.CollectionConverters._

object ResearchIO {
  private def javaValue(value: Any): Object = value match {
    case null => null
    case m: scala.collection.Map[_, _] =>
      m.iterator.map { case (k, v) => k.toString -> javaValue(v) }.toMap.asJava
    case s: Iterable[_] => s.map(javaValue).toSeq.asJava
    case other => other.asInstanceOf[Object]
  }
  def json(path: Path, values: Map[String, Any]): Unit = {
    Files.createDirectories(path.getParent)
    new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(path.toFile, javaValue(values))
  }
  def csvRow(path: Path, values: Seq[Any]): Unit = {
    val text = values.map(v => "\"" + Option(v).fold("")(_.toString).replace("\"", "\"\"") + "\"").mkString(",") + "\n"
    Files.writeString(path, text, StandardOpenOption.CREATE, StandardOpenOption.APPEND)
  }
  def checksum(table: org.apache.spark.sql.DataFrame): String = {
    import org.apache.spark.sql.functions._
    val values = table.columns.flatMap { name =>
      Seq(coalesce(sum(col(name).cast("double")), lit(0.0)).as(s"${name}_sum"),
        min(col(name)).as(s"${name}_min"), max(col(name)).as(s"${name}_max"))
    }
    table.agg(count(lit(1)).as("rows"), values.toIndexedSeq: _*).first().toString
  }
}
