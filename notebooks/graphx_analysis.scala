
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import spark.implicits._

val vdf = spark.read.parquet(
  "s3a://lake/gold/graph_analysis/graphx_input/vertices/"
)
val edf = spark.read.parquet(
  "s3a://lake/gold/graph_analysis/graphx_input/edges/"
)

val vertices: RDD[(VertexId, (String, String))] =
  vdf.select("id", "vertex_type", "business_id").rdd.map { r =>
    (r.getLong(0), (r.getString(1), r.getString(2)))
  }

val edges: RDD[Edge[String]] =
  edf.filter($"relationship" === "TRANSFERS_TO")
    .select("src", "dst", "relationship").rdd.map { r =>
      Edge(r.getLong(0), r.getLong(1), r.getString(2))
    }

val walletVertices = vertices.filter(_._2._1 == "WALLET")
val graph = Graph(walletVertices, edges)

val degreeRows = walletVertices
  .map { case (id, (_, businessId)) => (id, businessId) }
  .leftOuterJoin(graph.inDegrees)
  .leftOuterJoin(graph.outDegrees)
  .map { case (_, ((businessId, in), out)) =>
    (businessId, in.getOrElse(0), out.getOrElse(0))
  }

val degreeDF = degreeRows.toDF(
  "business_id", "inDegree", "outDegree"
)

degreeDF.write.mode("overwrite").parquet(
  "s3a://lake/gold/graph_analysis/graphx_degrees/"
)

println("=== EXPORT DEGRES GRAPHX ===")
println(s"Wallets exportes : ${degreeDF.count()}")
println("Export Parquet termine.")
