# SahlPay.ma — Plateforme Big Data d'analyse des transactions

## 1. Présentation du projet

**SahlPay.ma** est un projet académique simulant un écosystème de paiement mobile marocain. Il vise à exploiter les technologies Big Data pour collecter, stocker, traiter et analyser un volume important de transactions financières.

La plateforme permet notamment d'analyser les transactions par ville, de calculer les revenus, d'identifier les commerçants les plus performants et de préparer les données pour de futurs traitements analytiques.

Le projet est réalisé dans le cadre du module **Écosystème Big Data 2**.

## 2. Objectifs

- Mettre en place une infrastructure Big Data distribuée.
- Générer un historique de transactions synthétiques.
- Stocker les données dans un Data Lake.
- Traiter les données avec Apache Spark.
- Réaliser des analyses avec les RDD, DataFrames et Spark SQL.
- Transformer les données brutes en données structurées au format Parquet.
- Préparer une architecture évolutive pour les traitements Big Data ultérieurs.

## 3. Architecture technique

L'architecture actuelle repose sur les composants suivants :

| Composant | Technologie | Rôle |
|---|---|---|
| Orchestration | Docker Compose | Déploiement des services |
| Traitement distribué | Apache Spark 3.5.7 | Traitement des données |
| Stockage objet | MinIO | Data Lake |
| Messagerie | Apache Kafka | Infrastructure de messagerie |
| Environnement de travail | Jupyter Notebook | Développement PySpark |
| Langage | Python | Génération et traitement des données |
| Format brut | JSON / JSONL | Stockage Bronze |
| Format analytique | Parquet | Stockage Silver |

### Architecture de stockage

```text
MinIO
└── lake/
    ├── bronze/
    │   ├── history/
    │   │   └── transactions_history.jsonl
    │   └── reference/
    │       └── merchants.json
    │
    └── silver/
        └── transactions_history/
            ├── city=Rabat/
            ├── city=Fes/
            ├── city=Marrakech/
            └── ...
```

## 4. Structure du projet

```text
SahlPay/
│
├── data/
│   ├── merchants.json
│   └── transactions_history.jsonl
│
├── notebooks/
│   └── 01_spark_connection.ipynb
│
├── screenshots/
│   ├── 01_spark_master.png
│   ├── 02_minio_lake.png
│   ├── 03_spark_connection.png
│   └── 04_spark_dag.png
│
├── .gitignore
├── docker-compose.yml
├── Dockerfile.jupyter
├── Dockerfile.spark
├── producer.py
└── README.md
```

## 5. Génération des données

Le script `producer.py` permet de générer un historique synthétique de transactions.

Commande :

```bash
python producer.py --mode file --n 50000
```

Les fichiers générés sont :

- `transactions_history.jsonl` : historique des transactions.
- `merchants.json` : référentiel des commerçants.

Le jeu de données contient 50 000 transactions synthétiques.

## 6. Déploiement de l'infrastructure

Prérequis :

- Docker Desktop
- Docker Compose
- Python
- Un navigateur Web

Avant de démarrer, copiez `.env.example` vers `.env` et définissez des valeurs
locales robustes pour `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` et
`JUPYTER_TOKEN`. Le fichier `.env` est ignoré par Git.

Démarrer les services :

```bash
docker compose up -d
```

Construire les images personnalisées si nécessaire :

```bash
docker compose build
```

Vérifier les conteneurs :

```bash
docker compose ps
```

### Interfaces disponibles

| Service | Adresse |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Jobs UI | http://localhost:4040 |
| MinIO Console | http://localhost:9001 |
| Jupyter | http://localhost:8888 |

Les identifiants MinIO et le jeton Jupyter sont chargés depuis `.env` et ne
sont pas stockés dans le dépôt.

## 7. Travaux réalisés — Jalon 1

### Partie 1 : Infrastructure Big Data

- Déploiement de l'infrastructure avec Docker Compose.
- Configuration d'Apache Spark en mode Standalone.
- Mise en place d'un Master et de deux Workers.
- Configuration du stockage objet MinIO.
- Création du bucket `lake`.
- Création du topic Kafka `transactions` avec trois partitions.
- Connexion de PySpark au cluster Spark.

### Partie 2 : Spark Core et RDD

- Génération de 50 000 transactions.
- Chargement des données depuis MinIO.
- Transformation des données JSON en objets Python.
- Filtrage des transactions COMPLETED.
- Calcul du chiffre d'affaires par ville.
- Calcul du montant moyen par ville.
- Identification du Top 5 des commerçants.
- Étude du lineage et de `toDebugString()`.
- Analyse des Jobs, Stages, DAG et Shuffle.

### Partie 3 : Spark SQL et DataFrames

- Définition de schémas explicites avec `StructType`.
- Chargement des transactions et du référentiel commerçants.
- Agrégations avec DataFrame API et Spark SQL.
- Jointure entre transactions et commerçants.
- Analyse du chiffre d'affaires par catégorie et par ville.
- Création d'une UDF `amount_band`.
- Comparaison de la UDF avec l'expression native `when()`.
- Écriture des données au format Parquet.
- Partitionnement des données par ville.
- Analyse des plans d'exécution avec `explain(True)`.
- Comparaison des abstractions RDD et DataFrame.

## 8. Résultats obtenus

| Indicateur | Résultat |
|---|---:|
| Transactions générées | 50 000 |
| Commerçants référencés | 120 |
| Transactions COMPLETED | 37 482 |
| Workers Spark actifs | 2 |
| Partitions Kafka | 3 |
| Différences entre UDF et `when()` | 0 |

Les agrégations réalisées avec les RDD, les DataFrames et Spark SQL ont permis de vérifier la cohérence des résultats.

## 9. Évolutions prévues

Les prochaines étapes du projet pourront porter sur :

- L'ingestion des événements en temps réel avec Kafka.
- Le traitement des flux avec Spark Structured Streaming.
- La gestion des événements tardifs et des doublons.
- L'analyse des relations entre les comptes et les transactions.
- L'identification de comportements transactionnels suspects.

Ces fonctionnalités correspondent aux développements ultérieurs du projet et ne sont pas présentées comme déjà réalisées.

## 10. Avertissement

SahlPay.ma est un projet académique utilisant des données synthétiques. Il ne constitue pas un véritable service de paiement et ne traite aucune transaction financière réelle.