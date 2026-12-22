#!/usr/bin/env python3
"""Pilote de demonstration SahlPay.ma (Windows, macOS, Linux ; Python 3.9+, bibliotheque standard).

Prerequis : Docker Desktop demarre et la plateforme lancee (docker compose up -d --build).

    python demo.py check      etat des 6 conteneurs, du cluster Spark, du topic et du bucket
    python demo.py setup      cree le topic et le bucket, charge l'historique (50 000 lignes) et le referentiel
    python demo.py batch      Parties 1 a 3 : RDD, DataFrame, Spark SQL, jointure, UDF, Parquet
    python demo.py stream     Parties 4 et 5 : producteur + 6 requetes Structured Streaming (3 min)
    python demo.py restart    Partie 5 : arret de 2 min producteur actif, puis reprise sur checkpoint
    python demo.py gold       Partie 5 : table Gold en Delta Lake + DESCRIBE HISTORY
    python demo.py graph      Partie 6 : GraphFrames, GraphX (Scala), comparaison, anomalies
    python demo.py all        enchaine setup, batch, stream, gold, restart, gold, graph (environ 15 min)
    python demo.py producer start|stop|status
    python demo.py reset      repart d'un etat propre (topic et sorties streaming effaces, historique garde)

Chaque etape ecrit son journal dans runs/<date-heure>/.
"""
import argparse
import datetime
import json
import pathlib
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent
RUN_DIR = ROOT / "runs" / datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
JUPYTER, KAFKA, MINIO = "sahlpay-jupyter", "sahlpay-kafka", "sahlpay-minio"
CONTAINERS = [KAFKA, "sahlpay-spark-master", "sahlpay-spark-worker-1", "sahlpay-spark-worker-2", MINIO, JUPYTER]
PIPELINE = "/home/jovyan/project/pipeline"
IVY = "/home/jovyan/.ivy2-sahlpay"
S3A = "org.apache.hadoop:hadoop-aws:3.3.4"
PKG = {
    "batch": S3A,
    "stream": S3A + ",org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7",
    "delta": S3A + ",io.delta:delta-spark_2.12:3.2.1",
    "graph": S3A + ",io.graphframes:graphframes-spark3_2.12:0.9.0-spark3.5",
}
KAFKA_BIN = "/opt/kafka/bin"

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except AttributeError:
    pass


# ----------------------------------------------------------------------------- outils
def title(text):
    print("\n" + "=" * 78 + f"\n{text}\n" + "=" * 78, flush=True)


def fail(msg):
    print(f"\n[ERREUR] {msg}", flush=True)
    sys.exit(1)


def run(cmd, log=None, check=True, quiet=False):
    """Execute une commande, affiche sa sortie en direct et la copie dans runs/<...>/<log>.log."""
    out = None
    if log:
        RUN_DIR.mkdir(parents=True, exist_ok=True)
        out = open(RUN_DIR / f"{log}.log", "a", encoding="utf-8")
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, encoding="utf-8", errors="replace")
    lines = []
    for line in proc.stdout:
        lines.append(line)
        if out:
            out.write(line)
        if not quiet and not line.startswith((":: loading settings", "WARNING: Using incubator")):
            print(line, end="", flush=True)
    proc.wait()
    if out:
        out.close()
    if check and proc.returncode != 0:
        tail = "".join(lines[-15:])
        fail(f"la commande a echoue (code {proc.returncode}) : {' '.join(cmd[:6])} ...\n{tail}")
    return proc.returncode, "".join(lines)


def capture(cmd):
    p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")
    return p.returncode, (p.stdout or "") + (p.stderr or "")


def read_env():
    path = ROOT / ".env"
    if not path.exists():
        fail("fichier .env introuvable : copier .env.example en .env et le remplir (voir README).")
    env = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    for k in ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "JUPYTER_TOKEN"):
        if not env.get(k):
            fail(f"{k} est vide dans .env")
    return env


def mc(*args, check=True, quiet=False, log=None):
    env = read_env()
    host = "http://{}:{}@localhost:9000".format(urllib.parse.quote(env["MINIO_ROOT_USER"], safe=""),
                                               urllib.parse.quote(env["MINIO_ROOT_PASSWORD"], safe=""))
    return run(["docker", "exec", "-e", f"MC_HOST_local={host}", MINIO, "mc", "--config-dir", "/tmp/.mc", *args],
               check=check, quiet=quiet, log=log)


def kafka(*args, check=True, quiet=False):
    return run(["docker", "exec", KAFKA, f"{KAFKA_BIN}/{args[0]}", "--bootstrap-server", "kafka:9092", *args[1:]],
               check=check, quiet=quiet)


def submit(script, packages, *args, log):
    """spark-submit dans le conteneur jupyter (le Driver) vers le cluster Spark standalone."""
    cmd = ["docker", "exec", "-w", PIPELINE, JUPYTER, "spark-submit",
           "--master", "spark://spark-master:7077",
           "--conf", "spark.driver.host=jupyter", "--conf", "spark.driver.bindAddress=0.0.0.0",
           "--conf", "spark.driver.port=7078", "--conf", "spark.blockManager.port=7079",
           "--conf", f"spark.jars.ivy={IVY}", "--packages", packages, script, *args]
    return run(cmd, log=log)


def require_running():
    code, out = capture(["docker", "ps", "--format", "{{.Names}}"])
    if code != 0:
        fail("Docker ne repond pas : demarrer Docker Desktop puis relancer.")
    missing = [c for c in CONTAINERS if c not in out.split()]
    if missing:
        fail("conteneurs arretes : " + ", ".join(missing) + "\nLancer : docker compose up -d --build")
    code, _ = capture(["docker", "exec", JUPYTER, "test", "-d", PIPELINE])
    if code != 0:
        fail("le depot n'est pas monte dans le conteneur jupyter. Relancer : docker compose up -d --build")


def producer_running():
    code, _ = capture(["docker", "exec", JUPYTER, "pgrep", "-f", "producer.py --mode kafka"])
    return code == 0


def countdown(seconds, label):
    end = time.time() + seconds
    while True:
        left = int(end - time.time())
        if left <= 0:
            break
        print(f"\r{label} : encore {left:>3} s ", end="", flush=True)
        time.sleep(min(5, left))
    print(f"\r{label} : termine.{' ' * 20}", flush=True)


# ----------------------------------------------------------------------------- commandes
def cmd_check(_):
    title("ETAT DE LA PLATEFORME")
    code, out = capture(["docker", "ps", "--format", "{{.Names}}|{{.Status}}"])
    if code != 0:
        fail("Docker ne repond pas : demarrer Docker Desktop.")
    status = dict(line.split("|", 1) for line in out.splitlines() if "|" in line)
    for c in CONTAINERS:
        print(f"  {c:<24} {status.get(c, 'ARRETE')}")
    try:
        d = json.load(urllib.request.urlopen("http://localhost:8080/json/", timeout=5))
        print(f"\nSpark Master : {d['status']} | workers actifs : {d['aliveworkers']} | coeurs : {d['cores']}")
    except Exception as e:  # noqa: BLE001
        print(f"\nSpark Master injoignable sur http://localhost:8080 ({e})")
    if all(c in status for c in (KAFKA, MINIO)):
        _, topics = capture(["docker", "exec", KAFKA, f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--list"])
        print("Topic transactions :", "present" if "transactions" in topics.split() else "absent (lancer : python demo.py setup)")
        code, _ = mc("ls", "local/lake", check=False, quiet=True)
        print("Bucket lake :", "present" if code == 0 else "absent (lancer : python demo.py setup)")
    print("\nInterfaces web :")
    print("  Spark Master      http://localhost:8080")
    print("  Spark application http://localhost:4040   (pendant un traitement)")
    print("  Jupyter           http://localhost:8888   (token : JUPYTER_TOKEN du fichier .env)")
    print("  Console MinIO     http://localhost:9001   (identifiants : MINIO_ROOT_USER / MINIO_ROOT_PASSWORD)")


def cmd_setup(_):
    require_running()
    title("PARTIE 1 : TOPIC KAFKA, BUCKET MINIO ET DONNEES")
    _, topics = capture(["docker", "exec", KAFKA, f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--list"])
    if "transactions" not in topics.split():
        kafka("kafka-topics.sh", "--create", "--topic", "transactions", "--partitions", "3", "--replication-factor", "1")
    kafka("kafka-topics.sh", "--describe", "--topic", "transactions")
    mc("mb", "--ignore-existing", "local/lake")
    gen = ROOT / "data" / "generated"
    print("\nGeneration de l'historique (50 000 lignes, graine 42)...")
    run([sys.executable, str(ROOT / "producer_recovery.py"), "--n", "50000", "--seed", "42", "--output-dir", str(gen)])
    run(["docker", "cp", str(gen / "transactions_history.jsonl"), f"{MINIO}:/tmp/transactions_history.jsonl"], quiet=True)
    run(["docker", "cp", str(ROOT / "data" / "merchants.json"), f"{MINIO}:/tmp/merchants.json"], quiet=True)
    mc("cp", "--quiet", "/tmp/transactions_history.jsonl", "local/lake/bronze/history/transactions_history.jsonl")
    mc("cp", "--quiet", "/tmp/merchants.json", "local/lake/bronze/reference/merchants.json")
    mc("ls", "--recursive", "local/lake/bronze/")


def cmd_batch(_):
    require_running()
    title("PARTIES 1 A 3 : RDD, DATAFRAMES, SPARK SQL")
    submit("p1_p3_batch.py", PKG["batch"], log="p1_p3_batch")


def start_producer(rate=20, n=100000, seed=2026):
    if producer_running():
        print("Producteur deja actif.")
        return
    cmd = (f"python /home/jovyan/project/producer.py --mode kafka --bootstrap-servers kafka:9092 "
           f"--rate {rate} --late-rate 0.05 --late-minutes 15 --duplicate-rate 0.02 --seed {seed} --n {n} "
           f"> /tmp/sahlpay_producer.log 2>&1")
    run(["docker", "exec", "-d", JUPYTER, "sh", "-c", cmd], quiet=True)
    time.sleep(3)
    print("Producteur demarre :", "oui" if producer_running() else "NON (voir /tmp/sahlpay_producer.log)",
          f"| {rate} tx/s, 5 % de retards de 15 min, 2 % de doublons")


def stop_producer():
    if producer_running():
        capture(["docker", "exec", JUPYTER, "pkill", "-f", "producer.py --mode kafka"])
        print("Producteur arrete.")
    _, out = capture(["docker", "exec", JUPYTER, "sh", "-c", "tail -n 5 /tmp/sahlpay_producer.log 2>/dev/null"])
    if out.strip():
        print(out.strip())


def cmd_producer(a):
    require_running()
    if a.action == "start":
        start_producer(rate=a.rate)
    elif a.action == "stop":
        stop_producer()
    else:
        print("Producteur actif :", "oui" if producer_running() else "non")
        kafka("kafka-get-offsets.sh", "--topic", "transactions")


def cmd_stream(a):
    require_running()
    title(f"PARTIES 4 ET 5 : STRUCTURED STREAMING ({a.seconds} s)")
    start_producer()
    print("Spark UI pendant le traitement : http://localhost:4040/StreamingQuery/\n")
    submit("p4_p5_streaming.py", PKG["stream"], "full", str(a.seconds), log="p4_p5_streaming")
    print("\nLe producteur continue d'envoyer des messages (python demo.py producer stop pour l'arreter).")


def cmd_restart(a):
    require_running()
    title(f"PARTIE 5 : REPRISE SUR CHECKPOINT (arret {a.pause} s, producteur actif)")
    start_producer()
    countdown(a.pause, "Requete Silver arretee, le producteur continue")
    seconds = getattr(a, "restart_seconds", a.seconds)
    submit("p4_p5_streaming.py", PKG["stream"], "silver", str(seconds), log="p5_restart")


def cmd_gold(_):
    require_running()
    title("PARTIE 5 : TABLE GOLD EN DELTA LAKE")
    submit("p5_gold_delta.py", PKG["delta"], log="p5_gold_delta")


def cmd_graph(_):
    require_running()
    title("PARTIE 6 : GRAPHFRAMES (construction, motifs, export)")
    submit("p6_graph.py", PKG["graph"], "build", log="p6_graph")
    title("PARTIE 6 : GRAPHX EN SCALA (spark-shell)")
    run(["docker", "exec", "-w", PIPELINE, JUPYTER, "sh", "-c",
         "spark-shell --master spark://spark-master:7077 --conf spark.driver.host=jupyter --conf spark.ui.port=4041 "
         f"--conf spark.jars.ivy={IVY} --packages {S3A} -i p6_graphx.scala < /dev/null"], log="p6_graphx")
    title("PARTIE 6 : COMPARAISON GRAPHX / GRAPHFRAMES ET ANOMALIES")
    submit("p6_graph.py", PKG["graph"], "compare", log="p6_graph")
    RUN_DIR.mkdir(parents=True, exist_ok=True)
    if capture(["docker", "cp", f"{JUPYTER}:/tmp/sahlpay_subgraph.png", str(RUN_DIR / "sous_graphe.png")])[0] == 0:
        print("Figure du sous-graphe :", RUN_DIR / "sous_graphe.png")


def cmd_reset(_):
    require_running()
    title("REMISE A ZERO (historique et referentiel conserves)")
    stop_producer()
    _, topics = capture(["docker", "exec", KAFKA, f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--list"])
    if "transactions" in topics.split():
        kafka("kafka-topics.sh", "--delete", "--topic", "transactions")
        time.sleep(5)
    kafka("kafka-topics.sh", "--create", "--topic", "transactions", "--partitions", "3", "--replication-factor", "1")
    mc("mb", "--ignore-existing", "local/lake")
    for prefix in ("bronze/transactions_raw", "silver/transactions_clean", "gold", "checkpoints"):
        mc("rm", "--recursive", "--force", f"local/lake/{prefix}", check=False, quiet=True)
    print("Topic recree, sorties streaming, Gold et checkpoints effaces.")


def cmd_all(a):
    t0 = time.time()
    cmd_setup(a)
    cmd_batch(a)
    cmd_stream(a)
    cmd_gold(a)
    cmd_restart(a)
    cmd_gold(a)
    stop_producer()
    cmd_graph(a)
    title(f"DEMO COMPLETE en {int(time.time() - t0) // 60} min. Journaux : {RUN_DIR}")


def main():
    p = argparse.ArgumentParser(description="Demonstration de la plateforme SahlPay.ma",
                                formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    for name in ("check", "setup", "batch", "gold", "graph", "reset"):
        sub.add_parser(name)
    s = sub.add_parser("stream")
    s.add_argument("--seconds", type=int, default=180)
    r = sub.add_parser("restart")
    r.add_argument("--pause", type=int, default=120)
    r.add_argument("--seconds", type=int, default=90)
    pr = sub.add_parser("producer")
    pr.add_argument("action", choices=["start", "stop", "status"])
    pr.add_argument("--rate", type=int, default=20)
    al = sub.add_parser("all")
    al.add_argument("--seconds", type=int, default=180)
    al.add_argument("--pause", type=int, default=120)
    al.add_argument("--restart-seconds", type=int, default=90)
    a = p.parse_args()
    handler = {"check": cmd_check, "setup": cmd_setup, "batch": cmd_batch, "stream": cmd_stream,
               "restart": cmd_restart, "gold": cmd_gold, "graph": cmd_graph, "reset": cmd_reset,
               "producer": cmd_producer, "all": cmd_all}[a.command]
    try:
        handler(a)
    except KeyboardInterrupt:
        print("\nInterrompu. Le producteur peut encore tourner : python demo.py producer stop")
        sys.exit(130)


if __name__ == "__main__":
    main()
