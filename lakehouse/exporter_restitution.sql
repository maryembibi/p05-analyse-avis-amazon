-- =====================================================================
-- P05 - Extraits des tables gold Iceberg pour le tableau de bord
-- Ecrits dans C:\big_data_proj\restitution\<lot>\ (vu /projet dans le conteneur).
-- Le tableau de bord lit ces extraits : il n'a pas besoin d'acceder au cluster.
-- Variables : lot, min_tf, min_df
-- =====================================================================

INSERT OVERWRITE DIRECTORY 'file:///projet/restitution/${lot}/products'
USING csv OPTIONS (header 'true')
SELECT /*+ COALESCE(1) */
       parent_asin, review_count, ROUND(rating_avg, 4) AS rating_avg,
       ROUND(low_share, 4) AS low_share, ROUND(neutral_share, 4) AS neutral_share,
       ROUND(high_share, 4) AS high_share, first_month, last_month, active_months
FROM lake.gold.products
WHERE lot = '${lot}';

INSERT OVERWRITE DIRECTORY 'file:///projet/restitution/${lot}/top_terms'
USING csv OPTIONS (header 'true')
SELECT /*+ COALESCE(1) */ parent_asin, rang, term, tf_raw, df, tfidf
FROM (
  SELECT parent_asin, term, tf_raw, df, ROUND(tfidf, 4) AS tfidf,
         ROW_NUMBER() OVER (PARTITION BY parent_asin
                            ORDER BY tfidf DESC, tf_raw DESC, term ASC) AS rang
  FROM lake.gold.product_terms
  WHERE lot = '${lot}' AND tf_raw >= ${min_tf} AND df >= ${min_df}
) classement
WHERE rang <= 15;

INSERT OVERWRITE DIRECTORY 'file:///projet/restitution/${lot}/month_metrics'
USING csv OPTIONS (header 'true')
SELECT /*+ COALESCE(1) */
       parent_asin, review_month, review_count, ROUND(rating_avg, 4) AS rating_avg,
       low_count, neutral_count, high_count
FROM lake.gold.product_month_metrics
WHERE lot = '${lot}';

INSERT OVERWRITE DIRECTORY 'file:///projet/restitution/${lot}/provenance'
USING csv OPTIONS (header 'true')
SELECT /*+ COALESCE(1) */ * FROM (
  SELECT 'lake.gold.product_terms' AS table_iceberg, snapshot_id, CAST(committed_at AS STRING) AS committed_at,
         '${lot}' AS lot, 'tf_raw>=${min_tf}, df>=${min_df}' AS seuil_support
  FROM lake.gold.product_terms.snapshots ORDER BY committed_at DESC LIMIT 1
) a
UNION ALL
SELECT * FROM (
  SELECT 'lake.gold.product_month_metrics', snapshot_id, CAST(committed_at AS STRING),
         '${lot}', ''
  FROM lake.gold.product_month_metrics.snapshots ORDER BY committed_at DESC LIMIT 1
) b
UNION ALL
SELECT * FROM (
  SELECT 'lake.gold.products', snapshot_id, CAST(committed_at AS STRING), '${lot}', ''
  FROM lake.gold.products.snapshots ORDER BY committed_at DESC LIMIT 1
) c;
