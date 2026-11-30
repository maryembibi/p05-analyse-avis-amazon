-- =====================================================================
-- P05 - Requetes SQL reproductibles sur les tables Iceberg (exigence F08)
-- Variables : lot (ex. lot5pct), min_tf (2), min_df (3), min_avis (20)
-- Seuil de support : un terme n'est retenu que s'il apparait au moins
-- min_tf fois dans le produit et dans au moins min_df produits
-- (ecarte les fautes de frappe et termes uniques qui gonflent le TF-IDF).
-- =====================================================================

-- ---------- Schemas et stockage HDFS des tables (preuve Lakehouse) -------
SHOW TABLES IN lake.silver;
SHOW TABLES IN lake.gold;
DESCRIBE TABLE lake.gold.product_terms;
DESCRIBE TABLE lake.gold.product_month_metrics;

-- ---------- Q1 - Top-K : 10 termes caracteristiques par produit ----------
-- Pour les 3 produits les plus commentes du lot.
-- Tie-break stable : tfidf decroissant, puis tf_raw decroissant, puis terme alphabetique.
WITH classement AS (
  SELECT t.parent_asin, t.term, t.tf_raw, t.df, t.tfidf,
         ROW_NUMBER() OVER (PARTITION BY t.parent_asin
                            ORDER BY t.tfidf DESC, t.tf_raw DESC, t.term ASC) AS rang
  FROM lake.gold.product_terms t
  WHERE t.lot = '${lot}' AND t.tf_raw >= ${min_tf} AND t.df >= ${min_df}
),
produits_cibles AS (
  SELECT parent_asin, review_count
  FROM lake.gold.products
  WHERE lot = '${lot}'
  ORDER BY review_count DESC, parent_asin
  LIMIT 3
)
SELECT c.parent_asin, p.review_count AS nb_avis_produit, c.rang, c.term,
       c.tf_raw, c.df, ROUND(c.tfidf, 4) AS tfidf
FROM classement c
JOIN produits_cibles p ON c.parent_asin = p.parent_asin
WHERE c.rang <= 10
ORDER BY p.review_count DESC, c.parent_asin, c.rang;

-- ---------- Q2 - Tendance mensuelle du produit le plus commente ----------
-- Les mois sans avis n'apparaissent pas (absence, pas note nulle).
-- Les mois de moins de 5 avis sont signales.
SELECT m.parent_asin, m.review_month, m.review_count,
       ROUND(m.rating_avg, 2)                              AS note_moyenne,
       ROUND(m.low_count  / m.review_count, 3)             AS part_notes_basses,
       ROUND(m.high_count / m.review_count, 3)             AS part_notes_hautes,
       CASE WHEN m.review_count < 5 THEN 'effectif faible' ELSE '' END AS alerte
FROM lake.gold.product_month_metrics m
WHERE m.lot = '${lot}'
  AND m.parent_asin = (SELECT parent_asin FROM lake.gold.products
                       WHERE lot = '${lot}'
                       ORDER BY review_count DESC, parent_asin LIMIT 1)
ORDER BY m.review_month;

-- ---------- Q3 - Relier themes et notation ----------------------------------
-- Les 10 produits (>= min_avis avis) avec la plus forte part de notes basses (1-2),
-- et leurs 5 termes caracteristiques (avec seuil de support).
WITH produits_bas AS (
  SELECT parent_asin, review_count, rating_avg, low_share
  FROM lake.gold.products
  WHERE lot = '${lot}' AND review_count >= ${min_avis}
  ORDER BY low_share DESC, review_count DESC, parent_asin
  LIMIT 10
),
termes AS (
  SELECT parent_asin, term,
         ROW_NUMBER() OVER (PARTITION BY parent_asin
                            ORDER BY tfidf DESC, tf_raw DESC, term ASC) AS rang
  FROM lake.gold.product_terms
  WHERE lot = '${lot}' AND tf_raw >= ${min_tf} AND df >= ${min_df}
)
SELECT p.parent_asin, p.review_count AS nb_avis,
       ROUND(p.rating_avg, 2) AS note_moyenne,
       ROUND(p.low_share, 3)  AS part_notes_basses,
       array_join(transform(array_sort(collect_list(struct(t.rang, t.term))), x -> x.term), ', ')
         AS termes_caracteristiques
FROM produits_bas p
LEFT JOIN termes t ON t.parent_asin = p.parent_asin AND t.rang <= 5
GROUP BY p.parent_asin, p.review_count, p.rating_avg, p.low_share
ORDER BY part_notes_basses DESC, nb_avis DESC, p.parent_asin;

-- ---------- Versions Iceberg : historique des snapshots -------------------
SELECT committed_at, snapshot_id, operation
FROM lake.gold.product_terms.snapshots
ORDER BY committed_at;

SELECT lot, COUNT(*) AS lignes, COUNT(DISTINCT parent_asin) AS produits
FROM lake.gold.product_terms
GROUP BY lot
ORDER BY lot;
