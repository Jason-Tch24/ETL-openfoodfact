USE off_dm;

SELECT COUNT(*) AS n_dim_time FROM dim_time;
SELECT COUNT(*) AS n_dim_brand FROM dim_brand;
SELECT COUNT(*) AS n_dim_category FROM dim_category;
SELECT COUNT(*) AS n_dim_product_current FROM dim_product WHERE is_current = 1;
SELECT COUNT(*) AS n_fact FROM fact_nutrition_snapshot;

SELECT COUNT(*) AS rows_total,
       COUNT(DISTINCT CONCAT(product_sk,'-',time_sk)) AS rows_unique
FROM fact_nutrition_snapshot;

SELECT
  COUNT(*) AS n_total,
  SUM(nutriscore_grade IS NULL) AS n_null,
  ROUND(100 * SUM(nutriscore_grade IS NULL) / COUNT(*), 2) AS pct_null
FROM fact_nutrition_snapshot;

SELECT
  COUNT(*) AS n_total,
  SUM(energy_kcal_100g IS NULL) AS n_null,
  ROUND(100 * SUM(energy_kcal_100g IS NULL) / COUNT(*), 2) AS pct_null
FROM fact_nutrition_snapshot;

SELECT
  COUNT(*) AS n_total,
  SUM(brand_sk IS NULL) AS n_brand_null,
  ROUND(100 * SUM(brand_sk IS NULL) / COUNT(*), 2) AS pct_brand_null
FROM dim_product
WHERE is_current = 1;

SELECT
  COUNT(*) AS n_total,
  SUM(primary_category_sk IS NULL) AS n_cat_null,
  ROUND(100 * SUM(primary_category_sk IS NULL) / COUNT(*), 2) AS pct_cat_null
FROM dim_product
WHERE is_current = 1;

SELECT
  COUNT(*) AS n_total,
  SUM(product_name IS NULL OR LENGTH(TRIM(product_name))=0) AS n_empty,
  ROUND(100 * SUM(product_name IS NULL OR LENGTH(TRIM(product_name))=0) / COUNT(*), 2) AS pct_empty
FROM dim_product
WHERE is_current = 1;

SELECT
  b.brand_name,
  ROUND(AVG(f.completeness_score), 3) AS avg_completeness,
  COUNT(*) AS n_products
FROM fact_nutrition_snapshot f
JOIN dim_product p ON p.product_sk = f.product_sk
LEFT JOIN dim_brand b ON b.brand_sk = p.brand_sk
WHERE p.is_current = 1
GROUP BY b.brand_name
ORDER BY avg_completeness DESC
LIMIT 20;
