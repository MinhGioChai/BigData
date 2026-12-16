package algorithms

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

final case class WorkloadOutput(table: DataFrame, extra: Seq[DataFrame] = Seq.empty,
    release: () => Unit = () => ()) extends AutoCloseable {
  override def close(): Unit = {
    table.unpersist(blocking = true)
    extra.foreach(_.unpersist(blocking = true))
    release()
  }
}

object WorkloadOutput {
  def degree(vertices: DataFrame, partial: DataFrame, metric: String): DataFrame =
    vertices.select("id").join(partial, Seq("id"), "left")
      .select(col("id").as("vertex_id"), coalesce(col(metric).cast("long"), lit(0L)).as(metric))
}
