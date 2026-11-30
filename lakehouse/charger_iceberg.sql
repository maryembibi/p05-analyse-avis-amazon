-- =====================================================================
-- P05 - Chargement des tables Iceberg silver et gold depuis HDFS
-- Spark SQL sert ici UNIQUEMENT a importer les sorties de la preparation
-- et des jobs Java MapReduce dans des tables Iceberg (aucun recalcul).
--
-- Variables (spark-sql -d) :
--   lot         ex. lot5pct      (partition logique des tables : 5, 20 ou 100 % des produits)
--   silver_run  ex. lot5pct_nlp-v1_20261103-112818  (dossier silver, voir manifeste.json)
--   gold_run    ex. lot5pct_20261128-231500          (sous-dossier des sorties MR2/MR3 de ce run)
-- Rechargement d'un lot : ses lignes sont supprimees puis reinserees ;
-- chaque operation cree un snapshot Iceberg (historique conserve).
-- =====================================================================

CREATE NAMESPACE IF NOT EXISTS lake.silver;
CREATE NAMESPACE IF NOT EXISTS lake.gold;

-- ---------- 1. Vues temporaires sur les fichiers HDFS -------------------
CREATE OR REPLACE TEMPORARY VIEW v_notes
  (review_key STRING, parent_asin STRING, review_month STRING, rating DOUBLE)
USING csv
OPTIONS (path 'hdfs://namenode:8020/p05/silver/${silver_run}/notes', sep '\t', header 'false', mode 'FAILFAST');

CREATE OR REPLACE TEMPORARY VIEW v_tokens
  (review_key STRING, parent_asin STRING, tokens STRING)
USING csv
OPTIONS (path 'hdfs://namenode:8020/p05/silver/${silver_run}/tokens', sep '\t', header 'false', mode 'FAILFAST');

CREATE OR REPLACE TEMPORARY VIEW v_mr2
  (parent_asin STRING, term STRING, tf_raw INT, df INT, n_products INT, tfidf DOUBLE)
USING csv
OPTIONS (path 'hdfs://namenode:8020/p05/gold/mr2_product_tfidf/${gold_run}', sep '\t', header 'false', mode 'FAILFAST');

CREATE OR REPLACE TEMPORARY VIEW v_mr3
  (parent_asin STRING, review_month STRING, review_count INT, rating_sum DOUBLE, rating_avg DOUBLE,
   low_count INT, neutral_count INT, high_count INT)
USING csv
OPTIONS (path 'hdfs://namenode:8020/p05/gold/mr3_product_month/${gold_run}', sep '\t', header 'false', mode 'FAILFAST');

-- ---------- 2. Tables Iceberg (creees une seule fois) --------------------
CREATE TABLE IF NOT EXISTS lake.silver.reviews_clean (
  review_key    STRING    COMMENT 'cle technique anonyme (empreinte), remplace user_id',
  parent_asin   STRING    COMMENT 'identifiant produit',
  review_month  STRING    COMMENT 'mois AAAA-MM (UTC)',
  rating        DOUBLE    COMMENT 'note 1 a 5',
  tokens        STRING    COMMENT 'termes nettoyes (nlp-v1), NULL si aucun terme',
  lot           STRING    COMMENT 'lot de produits (selection md5)',
  silver_run    STRING    COMMENT 'run du preparateur (voir manifeste.json)',
  nlp_version   STRING,
  loaded_at     TIMESTAMP)
USING iceberg
PARTITIONED BY (lot)
COMMENT 'P05 silver : avis nettoyes, colonnes utiles et tracabilite';

CREATE TABLE IF NOT EXISTS lake.gold.product_terms (
  parent_asin   STRING,
  term          STRING,
  tf_raw        INT       COMMENT 'MR1 : occurrences du terme dans les avis du produit',
  df            INT       COMMENT 'MR2 : nombre de produits contenant le terme',
  n_products    INT       COMMENT 'N du manifeste',
  tfidf         DOUBLE    COMMENT 'MR2 : (1+ln tf) * ln((N+1)/(df+1))',
  lot           STRING,
  source_path   STRING    COMMENT 'sortie HDFS du job MR2',
  loaded_at     TIMESTAMP)
USING iceberg
PARTITIONED BY (lot)
COMMENT 'P05 gold : poids TF-IDF par produit et terme (MR1 + MR2)';

CREATE TABLE IF NOT EXISTS lake.gold.product_month_metrics (
  parent_asin   STRING,
  review_month  STRING,
  review_count  INT       COMMENT 'MR3 : nombre d avis du mois',
  rating_sum    DOUBLE,
  rating_avg    DOUBLE    COMMENT 'MR3 : somme / effectif',
  low_count     INT       COMMENT 'notes 1-2',
  neutral_count INT       COMMENT 'note 3',
  high_count    INT       COMMENT 'notes 4-5',
  lot           STRING,
  source_path   STRING    COMMENT 'sortie HDFS du job MR3',
  loaded_at     TIMESTAMP)
USING iceberg
PARTITIONED BY (lot)
COMMENT 'P05 gold : tendances mensuelles de notation (MR3)';

CREATE TABLE IF NOT EXISTS lake.gold.products (
  parent_asin   STRING,
  review_count  BIGINT    COMMENT 'somme des effectifs mensuels MR3',
  rating_avg    DOUBLE    COMMENT 'somme des notes / effectif (pas de moyenne de moyennes)',
  low_share     DOUBLE,
  neutral_share DOUBLE,
  high_share    DOUBLE,
  first_month   STRING,
  last_month    STRING,
  active_months INT       COMMENT 'mois ayant au moins un avis',
  lot           STRING,
  loaded_at     TIMESTAMP)
USING iceberg
PARTITIONED BY (lot)
COMMENT 'P05 gold : dimension produit derivee des sorties MR3';

-- ---------- 3. Rechargement du lot -------------------------------------
DELETE FROM lake.silver.reviews_clean        WHERE lot = '${lot}';
DELETE FROM lake.gold.product_terms          WHERE lot = '${lot}';
DELETE FROM lake.gold.product_month_metrics  WHERE lot = '${lot}';
DELETE FROM lake.gold.products               WHERE lot = '${lot}';

INSERT INTO lake.silver.reviews_clean
SELECT n.review_key, n.parent_asin, n.review_month, n.rating, t.tokens,
       '${lot}', '${silver_run}', 'nlp-v1', current_timestamp()
FROM v_notes n
LEFT JOIN v_tokens t ON n.review_key = t.review_key;

INSERT INTO lake.gold.product_terms
SELECT parent_asin, term, tf_raw, df, n_products, tfidf,
       '${lot}', 'hdfs:///p05/gold/mr2_product_tfidf/${gold_run}', current_timestamp()
FROM v_mr2;

INSERT INTO lake.gold.product_month_metrics
SELECT parent_asin, review_month, review_count, rating_sum, rating_avg,
       low_count, neutral_count, high_count,
       '${lot}', 'hdfs:///p05/gold/mr3_product_month/${gold_run}', current_timestamp()
FROM v_mr3;

INSERT INTO lake.gold.products
SELECT parent_asin,
       SUM(review_count),
       SUM(rating_sum) / SUM(review_count),
       SUM(low_count) / SUM(review_count),
       SUM(neutral_count) / SUM(review_count),
       SUM(high_count) / SUM(review_count),
       MIN(review_month), MAX(review_month), COUNT(*),
       '${lot}', current_timestamp()
FROM lake.gold.product_month_metrics
WHERE lot = '${lot}'
GROUP BY parent_asin;

-- ---------- 4. Controles de chargement (test T07) -----------------------
SELECT 'silver.reviews_clean' AS controle,
       (SELECT COUNT(*) FROM lake.silver.reviews_clean WHERE lot = '${lot}') AS lignes_iceberg,
       (SELECT COUNT(*) FROM v_notes) AS lignes_source
UNION ALL
SELECT 'gold.product_terms',
       (SELECT COUNT(*) FROM lake.gold.product_terms WHERE lot = '${lot}'),
       (SELECT COUNT(*) FROM v_mr2)
UNION ALL
SELECT 'gold.product_month_metrics',
       (SELECT COUNT(*) FROM lake.gold.product_month_metrics WHERE lot = '${lot}'),
       (SELECT COUNT(*) FROM v_mr3)
UNION ALL
SELECT 'gold.products (avis agreges)',
       (SELECT SUM(review_count) FROM lake.gold.products WHERE lot = '${lot}'),
       (SELECT COUNT(*) FROM v_notes);
