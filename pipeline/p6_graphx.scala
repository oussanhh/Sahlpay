// Partie 6 - GraphX en Scala (logique des cellules 29, 31 et 33 du notebook 04 et de notebooks/graphx_analysis.scala)
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import spark.implicits._

sc.setLogLevel("WARN")
val hc = sc.hadoopConfiguration
hc.set("fs.s3a.access.key", sys.env("MINIO_ROOT_USER"))
hc.set("fs.s3a.secret.key", sys.env("MINIO_ROOT_PASSWORD"))
hc.set("fs.s3a.endpoint", "http://minio:9000")
hc.set("fs.s3a.path.style.access", "true")
hc.set("fs.s3a.connection.ssl.enabled", "false")

println(s"Scala ${scala.util.Properties.versionNumberString} | Java ${System.getProperty("java.version")} | Spark ${spark.version}")
val vdf = spark.read.parquet("s3a://lake/gold/graph_analysis/graphx_input/vertices/")
val edf = spark.read.parquet("s3a://lake/gold/graph_analysis/graphx_input/edges/")
val vertices: RDD[(VertexId, (String, String))] =
  vdf.select("id", "vertex_type", "business_id").rdd.map(r => (r.getLong(0), (r.getString(1), r.getString(2))))
val edges: RDD[Edge[String]] =
  edf.select("src", "dst", "relationship").rdd.map(r => Edge(r.getLong(0), r.getLong(1), r.getString(2)))

val graph = Graph(vertices, edges)
println("=== GRAPHX : GRAPHE COMPLET ===")
println(s"Sommets : ${graph.vertices.count()} | Aretes : ${graph.edges.count()}")
println(s"Degre entrant max : ${graph.inDegrees.map(_._2).max()} | Degre sortant max : ${graph.outDegrees.map(_._2).max()}")

val walletVertices = vertices.filter(_._2._1 == "WALLET")
val transferEdges = edges.filter(_.attr == "TRANSFERS_TO")
val p2p = Graph(walletVertices, transferEdges)
println("=== SOUS-GRAPHE P2P (wallets) ===")
println(s"Wallets : ${p2p.vertices.count()} | Transferts : ${p2p.edges.count()}")
println(s"Degre entrant max : ${p2p.inDegrees.map(_._2).max()} | Degre sortant max : ${p2p.outDegrees.map(_._2).max()}")
val sizes = p2p.connectedComponents().vertices.map { case (_, c) => (c, 1) }.reduceByKey(_ + _)
println(s"Composantes connexes : ${sizes.count()} | taille max : ${sizes.values.max()}")
val ranks = p2p.pageRank(0.0001).vertices.join(walletVertices)
  .map { case (_, (rank, (_, w))) => (w, rank) }.sortBy(_._2, ascending = false)
println("=== TOP 5 PAGERANK ===")
ranks.take(5).foreach(println)

val degreeDF = walletVertices.map { case (id, (_, b)) => (id, b) }
  .leftOuterJoin(p2p.inDegrees).leftOuterJoin(p2p.outDegrees)
  .map { case (_, ((b, in), out)) => (b, in.getOrElse(0), out.getOrElse(0)) }
  .toDF("business_id", "inDegree", "outDegree")
degreeDF.write.mode("overwrite").parquet("s3a://lake/gold/graph_analysis/graphx_degrees/")
println(s"=== EXPORT DEGRES GRAPHX : ${degreeDF.count()} wallets ===")
System.exit(0)
