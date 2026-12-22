"""Verification Partie 6 : graphe GraphFrames (logique du notebook 04).

Usage : v4_graph.py build    (graphe, motifs, degres, export pour GraphX)
        v4_graph.py compare  (comparaison avec les degres GraphX, anomalies CALCULEES, figure NetworkX)
"""
import sys

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import session, banner

phase = sys.argv[1]
spark = session(f"SahlPay-Verif-Graph-{phase}")
G = "s3a://lake/gold/graph_analysis/"
from graphframes import GraphFrame  # noqa: E402  (disponible apres le demarrage de la session)

if phase == "build":
    silver = (spark.read.parquet("s3a://lake/silver/transactions_clean/")
              .withColumn("type", F.upper(F.trim("type"))).withColumn("status", F.upper(F.trim("status"))))
    banner("SILVER")
    print("Lignes :", silver.count())
    valid = silver.filter(F.col("payer_wallet").isNotNull() & F.col("device_id").isNotNull())
    print("Lignes valides pour le graphe :", valid.count())
    done = valid.filter((F.col("status") == "COMPLETED") & F.col("amount_mad").isNotNull() & F.col("payee_id").isNotNull())

    def money(t, rel):
        return (done.filter(F.col("type") == t).groupBy("payer_wallet", "payee_id")
                .agg(F.count("*").alias("edge_count"), F.sum("amount_mad").alias("total_amount_mad"))
                .select(F.col("payer_wallet").alias("src"), F.col("payee_id").alias("dst"),
                        F.lit(rel).alias("relationship"), "edge_count", "total_amount_mad"))

    device = (valid.select(F.col("payer_wallet").alias("src"), F.col("device_id").alias("dst")).distinct()
              .withColumn("relationship", F.lit("USES_DEVICE")).withColumn("edge_count", F.lit(1).cast("long"))
              .withColumn("total_amount_mad", F.lit(0.0)))
    edges = device.unionByName(money("P2M", "PAYS")).unionByName(money("P2P", "TRANSFERS_TO")).cache()
    banner("ARETES")
    edges.groupBy("relationship").agg(F.count("*").alias("aretes"), F.sum("edge_count").alias("liens"),
                                      F.round(F.sum("total_amount_mad"), 2).alias("montant")).show()

    ids = edges.select(F.col("src").alias("id")).union(edges.select(F.col("dst").alias("id"))).distinct()
    names = ids.withColumn("vertex_type", F.when(F.col("id").startswith("W-"), "WALLET")
                           .when(F.col("id").startswith("DEV-"), "DEVICE")
                           .when(F.col("id").startswith("M-"), "MERCHANT"))
    vertices = (names.withColumn("vid", F.row_number().over(Window.orderBy("id")).cast("long"))
                .select(F.col("vid").alias("id"), "vertex_type", F.col("id").alias("business_id")).cache())
    banner("SOMMETS")
    vertices.groupBy("vertex_type").count().show()
    print("Sommets :", vertices.count(), "| identifiants distincts :", vertices.select("id").distinct().count())
    s = vertices.select(F.col("business_id").alias("sb"), F.col("id").alias("src_id"))
    d = vertices.select(F.col("business_id").alias("db"), F.col("id").alias("dst_id"))
    eg = (edges.join(s, edges.src == s.sb).join(d, edges.dst == d.db)
          .select(F.col("src_id").alias("src"), F.col("dst_id").alias("dst"), "relationship", "edge_count",
                  "total_amount_mad").cache())
    print("Aretes :", edges.count(), "| converties :", eg.count())

    g = GraphFrame(vertices, eg)
    banner("MOTIF : APPAREIL PARTAGE")
    shared = (g.find("(a)-[e1]->(d); (b)-[e2]->(d)")
              .filter((F.col("e1.relationship") == "USES_DEVICE") & (F.col("e2.relationship") == "USES_DEVICE")
                      & (F.col("a.id") < F.col("b.id")))
              .select(F.col("a.business_id").alias("wallet_1"), F.col("b.business_id").alias("wallet_2"),
                      F.col("d.business_id").alias("device")))
    print("Paires :", shared.count())
    shared.groupBy("device").count().orderBy(F.desc("count")).show(10, truncate=False)
    tg = GraphFrame(vertices, eg.filter(F.col("relationship") == "TRANSFERS_TO"))
    cycles = tg.find("(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)").filter(
        (F.col("a.id") < F.col("b.id")) & (F.col("a.id") < F.col("c.id")))
    print("Cycles de transferts de longueur 3 :", cycles.count())
    fg = GraphFrame(vertices, eg.filter(F.col("relationship").isin("PAYS", "TRANSFERS_TO")))
    chains = fg.find("(a)-[e1]->(b); (b)-[e2]->(c)").filter(
        (F.col("e1.relationship") == "TRANSFERS_TO") & (F.col("e2.relationship") == "PAYS"))
    print("Chaines wallet -> wallet -> commercant :", chains.count())

    banner("DEGRES (sous-graphe financier)")
    w = vertices.filter(F.col("vertex_type") == "WALLET")
    metrics = (w.join(fg.inDegrees, "id", "left").join(fg.outDegrees, "id", "left").fillna(0, ["inDegree", "outDegree"]))
    metrics.orderBy(F.desc("inDegree")).select("business_id", "inDegree", "outDegree").show(5, truncate=False)
    vertices.write.mode("overwrite").parquet(G + "graphx_input/vertices/")
    eg.write.mode("overwrite").parquet(G + "graphx_input/edges/")
    shared.withColumn("motif", F.lit("SHARED_DEVICE")).write.mode("overwrite").parquet(G + "motifs_verif/")
    print("Export GraphX : sommets", spark.read.parquet(G + "graphx_input/vertices/").count(),
          "| aretes", spark.read.parquet(G + "graphx_input/edges/").count())

else:
    v = spark.read.parquet(G + "graphx_input/vertices/")
    e = spark.read.parquet(G + "graphx_input/edges/")
    w = v.filter(F.col("vertex_type") == "WALLET")
    wid = w.select(F.col("id").alias("wid"))
    p2p = (e.filter(F.col("relationship") == "TRANSFERS_TO").join(wid, e.src == wid.wid).drop("wid")
           .join(wid, e.dst == wid.wid).drop("wid").select("src", "dst"))
    gp = GraphFrame(w, p2p)
    gf = (w.select("business_id", "id").join(gp.inDegrees, "id", "left").join(gp.outDegrees, "id", "left")
          .select("business_id", F.coalesce("inDegree", F.lit(0)).alias("gf_in"), F.coalesce("outDegree", F.lit(0)).alias("gf_out")))
    gx = spark.read.parquet(G + "graphx_degrees/")
    cmp = gx.join(gf, "business_id")
    banner("COMPARAISON DES DEGRES GRAPHX / GRAPHFRAMES (sous-graphe P2P)")
    print("Wallets compares :", cmp.count(), "| wallets GraphX :", gx.count())
    print("Differences :", cmp.filter((F.col("inDegree") != F.col("gf_in")) | (F.col("outDegree") != F.col("gf_out"))).count())
    print("PageRank GraphFrames (top 5) :")
    gp.pageRank(resetProbability=0.15, tol=0.0001).vertices.orderBy(F.desc("pagerank")) \
        .select("business_id", F.round("pagerank", 4).alias("pagerank")).show(5, truncate=False)

    banner("ANOMALIES CALCULEES (et non saisies a la main)")
    src = v.select(F.col("id").alias("src"), F.col("business_id").alias("source_id"))
    dst = v.select(F.col("id").alias("dst"), F.col("business_id").alias("entity_id"), F.col("vertex_type").alias("t"))
    shared_dev = (e.filter(F.col("relationship") == "USES_DEVICE").join(src, "src").join(dst, "dst")
                  .groupBy("entity_id").agg(F.countDistinct("source_id").alias("observed_value"))
                  .filter("observed_value >= 3").withColumn("anomaly_type", F.lit("SHARED_DEVICE")))
    collector = (e.filter(F.col("relationship") == "TRANSFERS_TO").join(src, "src").join(dst, "dst")
                 .filter(F.col("t") == "WALLET").groupBy("entity_id")
                 .agg(F.countDistinct("source_id").alias("observed_value"))
                 .filter("observed_value >= 3").withColumn("anomaly_type", F.lit("COLLECTOR_ACCOUNT")))
    spark.sparkContext.setCheckpointDir("s3a://lake/checkpoints/graphframes/")
    comp = gp.connectedComponents().groupBy("component").count()
    largest = comp.agg(F.max("count")).first()[0]
    anomalies = (shared_dev.unionByName(collector)
                 .withColumn("threshold", F.lit(3))
                 .unionByName(spark.createDataFrame([("P2P_MAX_COMPONENT", int(largest), "LARGE_COMPONENT", 5)],
                                                    "entity_id string, observed_value int, anomaly_type string, threshold int")
                              .filter(F.col("observed_value") >= 5)))
    print("Composantes connexes P2P :", comp.count(), "| taille max :", largest)
    anomalies.orderBy("anomaly_type", F.desc("observed_value")).show(30, truncate=False)
    anomalies.write.mode("overwrite").partitionBy("anomaly_type").parquet(G + "anomalies_verif/")
    print("Export :", spark.read.parquet(G + "anomalies_verif/").count(), "lignes")

    edges_pd = (e.join(src, "src").join(dst, "dst")
                .filter(((F.col("relationship") == "USES_DEVICE") & F.col("entity_id").startswith("DEV-SHARED"))
                        | ((F.col("relationship") == "TRANSFERS_TO") & (F.col("entity_id") == "W-COLLECTOR-001")))
                .select("source_id", "entity_id", "relationship").toPandas())
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import networkx as nx
    gr = nx.DiGraph()
    for _, r in edges_pd.iterrows():
        gr.add_edge(r.source_id, r.entity_id)
    plt.figure(figsize=(11, 7))
    pos = nx.spring_layout(gr, seed=42, k=0.9)
    colors = ["#e05a47" if n.startswith("DEV-") else "#f2a33a" if n == "W-COLLECTOR-001" else "#8ab8e6" for n in gr]
    nx.draw(gr, pos, with_labels=True, node_color=colors, node_size=900, font_size=6, edge_color="#999999", arrows=True)
    plt.title("Sous-graphe des indicateurs : appareils DEV-SHARED-* et compte W-COLLECTOR-001")
    plt.tight_layout()
    plt.savefig("/tmp/verif/subgraph_verif.png", dpi=130)
    print("Figure : noeuds", gr.number_of_nodes(), "| aretes", gr.number_of_edges())
spark.stop()
