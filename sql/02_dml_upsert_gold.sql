USE off_dm;

INSERT INTO dim_time (date, year, month, day, week, iso_week)
SELECT s.date, s.year, s.month, s.day, s.week, s.iso_week
FROM stg_dim_time s
LEFT JOIN dim_time d ON d.date = s.date
WHERE d.time_sk IS NULL;

INSERT INTO dim_brand (brand_name)
SELECT s.brand_name
FROM stg_dim_brand s
LEFT JOIN dim_brand d ON d.brand_name = s.brand_name
WHERE d.brand_sk IS NULL;

INSERT INTO dim_category (category_code, category_name_fr, level, parent_category_code)
SELECT s.category_code,
       s.category_name_fr,
       s.level,
       s.parent_category_code
FROM stg_dim_category s
LEFT JOIN dim_category d ON d.category_code = s.category_code
WHERE d.category_sk IS NULL;

UPDATE dim_category c
JOIN stg_dim_category s ON s.category_code = c.category_code
SET c.category_name_fr = s.category_name_fr,
    c.level = s.level,
    c.parent_category_code = s.parent_category_code;

UPDATE dim_product dp
JOIN stg_dim_product s ON s.code = dp.code
SET dp.effective_to = CURDATE(),
    dp.is_current = 0
WHERE dp.is_current = 1
  AND (dp.attr_hash IS NULL OR dp.attr_hash <> s.attr_hash);

INSERT INTO dim_product
(code, product_name, brand_name, primary_category_code, effective_from, effective_to, is_current, attr_hash)
SELECT s.code,
       s.product_name,
       s.brand_name,
       s.primary_category_code,
       CURDATE(),
       NULL,
       1,
       s.attr_hash
FROM stg_dim_product s
LEFT JOIN dim_product dp ON dp.code = s.code AND dp.is_current = 1
WHERE dp.product_sk IS NULL;

INSERT INTO fact_nutrition_snapshot
(product_sk, time_sk,
 energy_kcal_100g, fat_100g, saturated_fat_100g, sugars_100g, salt_100g,
 proteins_100g, fiber_100g, sodium_100g, nutriscore_grade, nova_group,
 completeness_score, quality_issues_json)
SELECT dp.product_sk,
       dt.time_sk,
       f.energy_kcal_100g, f.fat_100g, f.saturated_fat_100g, f.sugars_100g, f.salt_100g,
       f.proteins_100g, f.fiber_100g, f.sodium_100g, f.nutriscore_grade, f.nova_group,
       f.completeness_score, f.quality_issues_json
FROM stg_fact_nutrition_snapshot f
JOIN dim_time dt ON dt.date = f.snapshot_date
JOIN dim_product dp ON dp.code = f.code AND dp.is_current = 1
ON DUPLICATE KEY UPDATE
  energy_kcal_100g = VALUES(energy_kcal_100g),
  fat_100g = VALUES(fat_100g),
  saturated_fat_100g = VALUES(saturated_fat_100g),
  sugars_100g = VALUES(sugars_100g),
  salt_100g = VALUES(salt_100g),
  proteins_100g = VALUES(proteins_100g),
  fiber_100g = VALUES(fiber_100g),
  sodium_100g = VALUES(sodium_100g),
  nutriscore_grade = VALUES(nutriscore_grade),
  nova_group = VALUES(nova_group),
  completeness_score = VALUES(completeness_score),
  quality_issues_json = VALUES(quality_issues_json);
