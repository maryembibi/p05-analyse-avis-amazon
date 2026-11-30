# P05 — Analyse distribuée des avis clients et des tendances

Projet Big Data — Mastère 1 IA & DS, ISIMa, 2026/2027
Binôme : [noms à compléter]

Chaîne Big Data sur **Amazon Reviews'23, catégorie Appliances** (McAuley Lab, UC San Diego) :
préparation contrôlée (bronze → silver), **3 jobs Hadoop MapReduce en Java** (fréquences, TF-IDF,
tendances mensuelles), **Lakehouse Apache Iceberg** sur HDFS (tables silver et gold), requêtes SQL
et tableau de bord.

```
Appliances.jsonl.gz ─► preparer_silver.py ─► HDFS /p05/silver ─┬─► MR1 (tf) ─► MR2 (TF-IDF) ─┐
   (bronze HDFS)        (Python, streaming)   tokens + notes   └─► MR3 (tendances) ─────────┤
                                                                                             ▼
             tableau de bord ◄── extraits ◄── requêtes SQL ◄── tables Iceberg (Spark SQL, intégration seule)
```

## Versions

| Composant | Version |
|---|---|
| Hadoop (HDFS, YARN, MapReduce) | 3.3.6 (image `apache/hadoop:3.3.6`), pseudo-distribué |
| Java des jobs | bytecode Java 8, compilé par Maven 3.9 / JDK 11 (image `maven:3.9-eclipse-temurin-11`) |
| Spark SQL (intégration Iceberg uniquement) | 3.5.3 (image `apache/spark:3.5.3`) |
| Apache Iceberg | 1.6.1 (`iceberg-spark-runtime-3.5_2.12`), catalogue `hadoop` sur HDFS |
| Python | 3.8+ (préparation, tableau de bord Streamlit) |
| Poste | Windows 11, Docker Desktop (WSL2), 12 Go RAM |

## Contenu du dépôt

| Chemin | Rôle |
|---|---|
| `explorer_dataset.py` | Profilage du fichier brut en streaming (schéma, rejets, doublons, notes, produits) |
| `preparer_silver.py` | Préparateur bronze → silver : validation, dédoublonnage, NLP v1, anonymisation, lot par hash, manifeste |
| `docker-compose.yml`, `hadoop.env` | Cluster : namenode, datanode, resourcemanager, nodemanager, spark |
| `p05-mapreduce/` | Projet Maven : `p05.mr1.FrequencesProduitTerme`, `p05.mr2.TfIdfProduit`, `p05.mr3.TendancesMensuelles` + jeux témoins |
| `lakehouse/` | Configuration Spark/Iceberg, chargement des tables, 3 requêtes SQL, extraits pour la restitution |
| `restitution/app.py` | Tableau de bord Streamlit (termes, tendances, effectifs, avertissements) |
| `pipeline.ps1` | Pipeline de bout en bout pour un lot (5, 20 ou 100 %), contrôles et mesures |
| `tests_jouets.ps1` | Tests de référence T01–T05 et NF04 avec valeurs attendues |
| `preuves/` | Journaux d'exécution, bilans de tests, mesures (`mesures.csv`) |

Les données (fichier brut, silver, extraits) ne sont pas versionnées : volume et conditions d'usage.

## Reproduire (Windows, PowerShell, depuis le dossier du dépôt)

**1. Données (zone bronze)**
```
curl.exe -O https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/Appliances.jsonl.gz
py explorer_dataset.py Appliances.jsonl.gz
```

**2. Pipeline complet d'un lot** (démarre le cluster, compile, prépare, lance MR1→MR2 et MR3,
contrôle, charge Iceberg, exécute les requêtes, exporte pour le tableau de bord, mesure)
```
powershell -ExecutionPolicy Bypass -File .\pipeline.ps1 -Pourcentage 5
powershell -ExecutionPolicy Bypass -File .\pipeline.ps1 -Pourcentage 20
powershell -ExecutionPolicy Bypass -File .\pipeline.ps1 -Pourcentage 100
```
Le premier lancement télécharge les images Docker et le runtime Iceberg (plusieurs minutes).

**3. Tests de référence sur jeux témoins**
```
powershell -ExecutionPolicy Bypass -File .\tests_jouets.ps1
```

**4. Tableau de bord**
```
py -m pip install streamlit pandas altair
py -m streamlit run restitution\app.py
```

### Étapes manuelles équivalentes (pour comprendre ou déboguer)

```
docker compose up -d
py preparer_silver.py Appliances.jsonl.gz --pourcentage 5
docker run --rm -v "${PWD}\p05-mapreduce:/app" -v p05-maven:/root/.m2 -w /app maven:3.9-eclipse-temurin-11 mvn -q package
docker exec namenode hdfs dfs -mkdir -p /p05/bronze /p05/silver
docker exec namenode hdfs dfs -put /projet/Appliances.jsonl.gz /p05/bronze/
docker exec namenode hdfs dfs -put /projet/silver/<run_silver> /p05/silver/
docker exec namenode yarn jar /projet/p05-mapreduce/target/p05-mapreduce.jar p05.mr1.FrequencesProduitTerme /p05/silver/<run_silver>/tokens /p05/gold/mr1_product_tf/<run>
docker exec namenode yarn jar /projet/p05-mapreduce/target/p05-mapreduce.jar p05.mr2.TfIdfProduit -D p05.N=<N du manifeste> /p05/gold/mr1_product_tf/<run> /p05/gold/mr2_product_tfidf/<run>
docker exec namenode yarn jar /projet/p05-mapreduce/target/p05-mapreduce.jar p05.mr3.TendancesMensuelles /p05/silver/<run_silver>/notes /p05/gold/mr3_product_month/<run>
docker exec spark /opt/spark/bin/spark-sql -d lot=lot5pct -d silver_run=<run_silver> -d gold_run=<run> -f /projet/lakehouse/charger_iceberg.sql
docker exec spark /opt/spark/bin/spark-sql -d lot=lot5pct -d min_tf=2 -d min_df=3 -d min_avis=20 -f /projet/lakehouse/requetes.sql
docker exec spark /opt/spark/bin/spark-sql -d lot=lot5pct -d min_tf=2 -d min_df=3 -f /projet/lakehouse/exporter_restitution.sql
```

Interfaces : HDFS http://localhost:9870 — YARN http://localhost:8088

## Stockage HDFS

| Chemin | Contenu |
|---|---|
| `/p05/bronze/` | `Appliances.jsonl.gz` brut + `profil_dataset.json` |
| `/p05/silver/<run_silver>/` | `tokens/`, `notes/`, `anomalies.tsv`, `manifeste.json` |
| `/p05/gold/mr1_product_tf/<run>/` | `parent_asin, term, tf_raw` |
| `/p05/gold/mr2_product_tfidf/<run>/` | `parent_asin, term, tf_raw, df, N, tfidf` |
| `/p05/gold/mr3_product_month/<run>/` | `parent_asin, month, review_count, rating_sum, rating_avg, low, neutral, high` |
| `/p05/lakehouse/` | Entrepôt Iceberg (métadonnées + fichiers Parquet) du catalogue `lake` |

Chaque run écrit dans un nouveau dossier (`<lot>_<date>`) ; les jobs refusent d'écraser une sortie.

## Tables Iceberg (catalogue `lake`, partitionnées par `lot`)

| Table | Contenu |
|---|---|
| `lake.silver.reviews_clean` | Avis nettoyés : `review_key` (anonyme), `parent_asin`, `review_month`, `rating`, `tokens`, traçabilité (`lot`, `silver_run`, `nlp_version`, `loaded_at`) |
| `lake.gold.product_terms` | Sorties MR1 + MR2 : `tf_raw`, `df`, `n_products`, `tfidf`, `source_path` |
| `lake.gold.product_month_metrics` | Sorties MR3 : effectifs, somme et moyenne des notes, 3 classes, `source_path` |
| `lake.gold.products` | Dimension produit dérivée des sorties MR3 (sommes exactes, pas de moyenne de moyennes) |

Requêtes (`lakehouse/requetes.sql`) : **Q1** Top-10 termes par produit (seuil de support `tf ≥ 2`, `df ≥ 3`,
départage stable), **Q2** tendance mensuelle avec alerte d'effectif faible, **Q3** produits les plus mal notés
et leurs termes caractéristiques, plus l'historique des snapshots Iceberg.

## Décisions principales

- Clé produit `parent_asin` ; document TF-IDF = ensemble des avis d'un produit ; N lu dans le manifeste
- Dédoublonnage par empreinte `user_id | parent_asin | timestamp | texte` ; `user_id` jamais conservé en silver
- Lots déterministes par `md5(parent_asin)` (5 %, 20 %, 100 %), jamais les premières lignes
- NLP v1 sans deep learning : minuscules, HTML/URL retirés, stop words anglais, négations conservées
- Combiner dans MR1 et MR3 (additions associatives) ; pas de Combiner dans MR2 (df exige la liste complète)
- HashPartitioner par défaut sur des clés composites (produit, terme) et (produit, mois) : répartit le skew
- Spark SQL limité à l'intégration Iceberg et aux requêtes ; tous les calculs statistiques sont en MapReduce
- Seuils pédagogiques paramétrables : 20 avis par produit, 5 avis par mois, support `tf ≥ 2` et `df ≥ 3`

## Dépannage

- `docker compose up` échoue : démarrer Docker Desktop et attendre « Engine running ».
- Spark manque de mémoire (lot 100 %) : donner 8 Go à WSL2 (`%UserProfile%\.wslconfig` : `[wsl2]` puis `memory=8GB`), redémarrer Docker Desktop.
- Script bloqué par la politique d'exécution : lancer avec `powershell -ExecutionPolicy Bypass -File ...`.

## Source

Hou et al., *Bridging Language and Items for Retrieval and Recommendation*, 2024 — arXiv:2403.03952 —
https://amazon-reviews-2023.github.io/
