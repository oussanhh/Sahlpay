# SahlPay.ma : à vérifier ou compléter avant le rendu

Mise à jour du 22/12/2026, après la **ré-exécution complète** de la plateforme sur ce PC : `docker compose up -d --build`, puis les Parties 1 à 6 rejouées de bout en bout. Les preuves (logs, captures, scripts) sont dans `Preuves_verification/`, et le rapport les intègre en section 9.

## 1. Preuves d'exploitation : faites

| Preuve demandée | Résultat | Où |
|---|---|---|
| Console avec plusieurs micro-batchs | 77 blocs « Batch: N » | `logs/v2_full.log` |
| Rejet par watermark | 163 lignes écartées par Silver (retards de 15 min) | `logs/v2_full.log` |
| Contenu du lac MinIO | bronze, silver, gold, checkpoints (2 996 objets) | `logs/minio_lake.txt` |
| `kafka-consumer-groups.sh` | Aucun groupe : Spark garde ses offsets dans le checkpoint | `logs/consumer_groups.txt` |
| Reprise après 2 min d'arrêt, producteur actif | Même `id` ; le batch 19 repart de `offsets/18` ; Silver passe de 3 607 à 8 248 lignes ; 0 doublon, 0 perte | `logs/v2_restart.log` |
| Historique Delta | Versions 0 et 1, *time travel* vérifié | `logs/v3_gold_v1.log` |
| Spark UI | 2 workers, 6 requêtes streaming actives | `captures/` |
| Temps d'exécution | RDD 0,33 s, DataFrame 0,04 s, UDF 0,42 s contre 0,22 s pour `when` (indicatif) | `logs/v1_batch.log` |

La plateforme est **toujours démarrée** sur ce PC. Pour l'arrêter : `docker compose down` dans `Sahlpay_git`. Ajouter `-v` efface aussi les volumes Kafka et MinIO.

## 2. Écarts au cahier des charges à corriger ou à assumer

- **Top 5 commerçants** : le notebook 01 classe par chiffre d'affaires. Le cahier demande un classement **par nombre de paiements validés** : M-0081 (243), M-0112 (243), M-0097 (236), M-0012 (235), M-0066 (229). Ce résultat est confirmé sur le cluster, mais une cellule `reduceByKey` sur `(merchant_id, 1)` reste à ajouter au notebook.
- **Référentiel** : 120 commerçants au lieu de 300 (`build_merchants(count=120)`).
- **Doublons en batch** : 992 lignes en double ne sont pas retirées (36 741 COMPLETED distinctes contre 37 482).
- **Gold** : calculé **en batch** depuis Silver, pas par `writeStream` Delta.
- **Anomalies** : dans le notebook 04 (cellule 41), la table `anomalies` est **saisie à la main** (valeurs 6, 4, 5 et 0). Il faut la calculer ; le script `v4_graph.py compare` montre comment.
- **Seuil d'anomalies** : un seuil fixe de 3 signale 182 entités sur le flux de vérification, dont 175 appareils ordinaires. Il faut un seuil relatif.
- **Ligne Silver invalide** (run des notebooks) : prévoir un filtre qualité `amount_mad IS NOT NULL`.
- **Petits fichiers** : Silver compte 1 141 objets pour 5,4 Mio. Prévoir une compaction ou un sink Delta.

## 3. Faits à confirmer

- **Auteurs** : la page de garde et la diapo 1 reprennent les trois noms du rapport du Jalon 1 (Kelmous Soufiane, Abdellah Elmir, Youssef Al Oumami, groupe 5ia/G8). Vous parlez d'un binôme : à corriger si besoin.
- **Notebook 02** : le rapport indique 297 cellules (293 exécutées, 283 avec sortie), d'après le dépôt. Le prompt du binôme annonçait 293/290/279.
- **`data/transactions_history.jsonl`** : il ne contient que 100 lignes dans le dernier commit. Pour retrouver les 50 000 lignes : `python producer_recovery.py --n 50000 --seed 42`. Seul `event_time` change, car il dépend de l'heure courante ; les agrégats sont identiques.
- **Anomalies du run des notebooks** : 5 des 6 wallets sur `DEV-SHARED-001` correspondent à la transaction d'index 0 des lancements du producteur (graines 42, 123, 456, 789, 999). W-017718 n'a pas été rattaché.

## 4. Sécurité (avant le rendu)

- Les notebooks publiés sur GitHub contiennent les identifiants MinIO en clair, ainsi que des essais avec `minioadmin`. Il faut **changer le mot de passe** dans `.env` et **effacer le code et les sorties concernés**. Retirer seulement le fichier ne suffit pas, car l'historique Git les conserve.
- Le **token Jupyter** défini dans `.env` est trop court et facile à deviner (il reprend le nom du projet). Il faut le remplacer par une valeur aléatoire.
- `.env` est présent dans `SahlPay.zip` : ne pas diffuser l'archive telle quelle. Une copie de `.env` a aussi été placée dans `Sahlpay_git/` pour lancer Docker. Elle est ignorée par Git (`.gitignore`), mais il ne faut pas la forcer dans un commit.

## 5. Reproductibilité (recommandé)

- Ajouter au `Dockerfile.jupyter` les JAR Delta 3.2.1 et `graphframes-py 0.9.1`, aujourd'hui installés depuis les notebooks.
- Figer l'image MinIO (`cgr.dev/chainguard/minio:latest` → tag précis). Figer aussi Python sur les workers : `Dockerfile.spark` installe 3.11.0rc1, alors que le driver tourne en 3.11.6.
- **README** : il ne décrit que le Jalon 1. Ajouter les Parties 4 à 6, les versions et l'ordre d'exécution (voir `Preuves_verification/LISEZMOI.md`).

## 6. Fichiers livrés

- `Rapport_Final_SahlPay.pdf` / `.docx` : rapport général détaillé (44 pages) couvrant les jalons 1 et 2 : technologies en détail, données, six parties avec code et captures, performances, sécurité, perspectives, annexes
- `Rapport_Synthese_SahlPay.pdf` / `.docx` : version courte de 9 pages, conforme à la limite de 10 pages du cahier des charges
- `Presentation_SahlPay.pptx` : 14 diapositives, environ 10 minutes, notes orateur sur chaque diapositive
- `Guide_Technologies_SahlPay.pdf` / `.docx` : 8 pages (technologies, choix, glossaire, questions du jury)
- `Preuves_verification/` : logs, captures et scripts de la ré-exécution
- ce fichier
