# SahlPay.ma : plateforme Big Data pour un portefeuille mobile

Projet du module **Écosystème Big Data 2** (EMSI, 5e année, 2026/2027).

SahlPay.ma est un portefeuille mobile marocain **fictif**. Ses clients paient chez des commerçants (P2M) ou s'envoient de l'argent (P2P). La plateforme reçoit les transactions en temps réel, les nettoie, calcule des indicateurs par ville et repère des structures inhabituelles dans un graphe, par exemple un appareil partagé par beaucoup de comptes ou un compte collecteur. Les données sont **synthétiques**, et les signaux trouvés sont à vérifier par un analyste : ce ne sont pas des preuves de fraude.

```
producer.py ──► Kafka (topic transactions, 3 partitions) ──► Spark Structured Streaming
                                                                     │
           MinIO, bucket lake :  bronze (JSON brut) ─► silver (Parquet) ─► gold (Delta Lake)
                                                                     │
                                                 GraphFrames (Python) + GraphX (Scala)
```

| Service | Image | Rôle | Port(s) |
|---|---|---|---|
| kafka | apache/kafka:4.1.1 (KRaft) | Bus d'événements | 9092 (interne), 9094 (hôte) |
| spark-master | spark:3.5.7 | Cluster Manager | 8080 (UI), 7077 |
| spark-worker-1 et 2 | sahlpay-spark:3.5.7 | Executors (2 cœurs, 1 Go chacun) | 8081, 8082 |
| minio | chainguard/minio | Stockage S3 (bucket `lake`) | 9000, 9001 (console) |
| jupyter | sahlpay-jupyter:3.5.7 | Driver PySpark, notebooks | 8888, 4040 |

---

## 1. Prérequis

| Élément | Version / remarque |
|---|---|
| Docker Desktop | Récent, **démarré** (sous Windows : moteur WSL 2) |
| Mémoire allouée à Docker | **6 Go minimum** (8 Go conseillés). Réglage : Docker Desktop → Settings → Resources |
| Espace disque | Environ 15 Go libres (images et dépendances) |
| Python sur la machine | 3.9 ou plus récent ; seulement la bibliothèque standard pour `demo.py` |
| Git | Pour cloner le dépôt |
| Internet | Nécessaire **uniquement pour la première construction** (≈ 4 Go à télécharger). Ensuite, la démo fonctionne sans Internet. |

Ports à laisser libres : 4040, 7077, 8080, 8081, 8082, 8888, 9000, 9001, 9092, 9094.

## 2. Installation (une seule fois, la veille de la démo)

```bash
git clone https://github.com/oussanhh/Sahlpay.git
cd Sahlpay
```

Créer le fichier `.env` à partir du modèle (Windows : `copy .env.example .env`, macOS/Linux : `cp .env.example .env`), puis le remplir :

```
MINIO_ROOT_USER=sahlpay
MINIO_ROOT_PASSWORD=<au moins 8 caractères>
JUPYTER_TOKEN=<une valeur longue et aléatoire>
```

`.env` est ignoré par Git : ne jamais le committer.

Construire et démarrer la plateforme :

```bash
docker compose up -d --build
```

Comptez **15 à 30 minutes** la première fois. L'image Jupyter télécharge aussi les dépendances Spark (S3A, Kafka, Delta, GraphFrames) pour que la démo ne dépende plus d'Internet. Les fois suivantes, le démarrage prend quelques secondes.

Vérifier que tout est prêt :

```bash
python demo.py check
```

Attendu : 6 conteneurs `Up`, `Spark Master : ALIVE | workers actifs : 2 | coeurs : 4`.

> **Si le projet a déjà tourné sur ce PC** (anciens conteneurs ou anciens volumes) : arrêter d'abord l'ancienne version (`docker compose down` dans l'ancien dossier), puis lancer `python demo.py reset` après `python demo.py setup`. Le topic et les sorties streaming repartent ainsi de zéro.

## 3. Lancer la démo

Toute la démo, d'une traite (environ 20 minutes) :

```bash
python demo.py all
```

Ou étape par étape, ce qui est plus pratique pour commenter pendant la soutenance :

| Commande | Ce qui se passe | Durée | À montrer |
|---|---|---|---|
| `python demo.py setup` | Crée le topic (3 partitions) et le bucket `lake`, génère l'historique de 50 000 transactions, charge le référentiel | 1 min | Console MinIO http://localhost:9001 |
| `python demo.py batch` | Parties 1 à 3 : RDD, lineage, DataFrame = SQL, jointure broadcast, UDF contre `when`, Parquet, temps | 1 min | Spark Master http://localhost:8080 |
| `python demo.py stream` | Parties 4 et 5 : démarre le producteur et 6 requêtes streaming (Bronze, Silver, ville × statut, 3 fenêtres) pendant 3 min | 3,5 min | http://localhost:4040/StreamingQuery/ |
| `python demo.py gold` | Table Gold en Delta Lake, `DESCRIBE HISTORY` | 1 min | Versions Delta |
| `python demo.py restart` | Silver arrêtée 2 min pendant que le producteur continue, puis relancée sur son checkpoint | 4 min | Même `id`, reprise aux bons offsets, 0 doublon |
| `python demo.py graph` | Partie 6 : GraphFrames (motifs, degrés), GraphX en Scala (PageRank, composantes), comparaison, anomalies | 3 min | `DEV-SHARED-001`, `W-COLLECTOR-001` |
| `python demo.py producer stop` | Arrête le producteur | — | — |

Options utiles : `python demo.py stream --seconds 60`, `python demo.py restart --pause 30 --seconds 60`. Pour une démo courte, voir le scénario plus bas.

Chaque étape écrit son journal dans `runs/<date-heure>/` (ignoré par Git).

### Résultats attendus

| Étape | Valeurs de contrôle |
|---|---|
| batch | 50 000 lignes, **37 482 COMPLETED**, Rabat 490 240,13 MAD, `RDD = DataFrame = SQL : True`, `Differences UDF / when : 0`, `BroadcastHashJoin` |
| stream | 6 requêtes `active=True exception=None` ; Silver : `0` couple en double, `0` ligne absente de Kafka ; lignes rejetées par le watermark > 0 |
| restart | Même `id` qu'au premier lancement ; le premier batch repart exactement des derniers offsets ; plus de lignes Silver, toujours 0 doublon |
| gold | `DESCRIBE HISTORY` : une ligne par écriture (version 0, puis 1…) |
| graph | `DEV-SHARED-001` et `DEV-SHARED-002` partagés par des dizaines de wallets ; `W-COLLECTOR-001` en tête du PageRank ; `Differences : 0` entre GraphX et GraphFrames |

Les volumes exacts du streaming varient d'une exécution à l'autre, car ils dépendent de l'heure et de la durée.

### Scénario de soutenance (≈ 10 min)

1. `python demo.py check` et l'interface Spark Master : 2 workers, 4 cœurs.
2. `python demo.py batch` : commenter le lineage, la jointure broadcast et la comparaison UDF / `when`.
3. `python demo.py stream --seconds 90` : montrer l'onglet Structured Streaming et la console des micro-batchs.
4. `python demo.py restart --pause 30 --seconds 45` : la reprise au bon offset, sans doublon.
5. `python demo.py gold` puis `python demo.py graph` : l'historique Delta, les motifs et le PageRank.

Astuce : lancer `setup` avant l'arrivée du jury.

## 4. Notebooks (travail d'origine)

Les notebooks du dossier `notebooks/` contiennent le travail réalisé et ses sorties : `01_spark_connection` (Parties 1 à 3), `02_structured_streaming` (Parties 4 et 5), `03_gold_delta`, `04_graph_analysis` et `graphx_analysis.scala`. Ouvrir Jupyter sur http://localhost:8888 avec le token du fichier `.env`.

Les scripts du dossier `pipeline/` reprennent la même logique en version exécutable d'un bloc. C'est ce que lance `demo.py`. Les identifiants MinIO y sont lus depuis l'environnement, jamais écrits dans le code.

## 5. Arrêter et nettoyer

```bash
python demo.py producer stop     # arrête le producteur
docker compose stop              # arrête les conteneurs (données conservées)
docker compose down              # supprime les conteneurs (données conservées dans les volumes)
docker compose down -v           # supprime aussi les volumes Kafka et MinIO (efface toutes les données)
```

## 6. Dépannage

| Symptôme | Solution |
|---|---|
| `Docker ne repond pas` | Démarrer Docker Desktop et attendre « Engine running » |
| `Conflict. The container name "/sahlpay-..." is already in use` | Une ancienne version tourne depuis un autre dossier : `docker compose down` dans ce dossier, ou `docker rm -f sahlpay-kafka sahlpay-spark-master sahlpay-spark-worker-1 sahlpay-spark-worker-2 sahlpay-minio sahlpay-jupyter` |
| `port is already allocated` | Un autre programme utilise le port : le fermer, ou arrêter l'autre conteneur |
| `fichier .env introuvable` ou `Set MINIO_ROOT_USER in .env` | Créer `.env` à partir de `.env.example` (étape 2) |
| MinIO redémarre en boucle | `MINIO_ROOT_PASSWORD` doit compter au moins 8 caractères |
| Workers absents, tâches très lentes, `Initial job has not accepted any resources` | Donner au moins 6 Go à Docker. Un seul traitement Spark à la fois : attendre la fin du précédent |
| Erreur de streaming sur les offsets après une ancienne exécution | `python demo.py reset`, puis relancer l'étape |
| `le depot n'est pas monte dans le conteneur jupyter` | `docker compose up -d --build` (recrée le conteneur avec le nouveau montage) |

## 7. Structure du dépôt

```
docker-compose.yml       6 services
Dockerfile.spark         workers Spark 3.5.7 + Python 3.11
Dockerfile.jupyter       Jupyter + PySpark 3.5.7 + dépendances Maven pré-téléchargées
.env.example             modèle des secrets (copier en .env)
demo.py                  pilote de démonstration (bibliothèque standard Python)
producer.py              générateur : --mode file (historique) ou --mode kafka (flux)
producer_recovery.py     générateur d'historique seul (sans Kafka)
pipeline/                scripts Spark lancés par demo.py (Parties 1 à 6)
notebooks/               notebooks d'origine avec leurs sorties
data/                    merchants.json (120 commerçants), extrait d'historique
docs/                    rapport final (PDF, Word), présentation, guide des technologies, preuves de vérification
screenshots/             captures du Jalon 1
```

## 8. Versions

Spark 3.5.7 · Scala 2.12.18 · Java 17 · Python 3.11 · Kafka 4.1.1 (KRaft) · hadoop-aws 3.3.4 · AWS SDK 1.12.262 · Delta Lake 3.2.1 · GraphFrames 0.9.0 (Spark 3.5).

Optionnel : pour lancer le producteur depuis la machine hôte plutôt que depuis le conteneur, utiliser `pip install -r requirements.txt`, puis `python producer.py --mode kafka --rate 20`, qui se connecte via `localhost:9094`.
