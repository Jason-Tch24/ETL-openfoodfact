CREATE DATABASE IF NOT EXISTS off_dm CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE off_dm;

DROP TABLE IF EXISTS fact_nutrition_snapshot;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_category;
DROP TABLE IF EXISTS dim_brand;
DROP TABLE IF EXISTS dim_time;

CREATE TABLE dim_time (
  time_sk INT AUTO_INCREMENT PRIMARY KEY,
  date DATE NOT NULL,
  year INT NOT NULL,
  month INT NOT NULL,
  day INT NOT NULL,
  week INT NOT NULL,
  iso_week INT NOT NULL,
  UNIQUE KEY uq_dim_time_date (date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE dim_brand (
  brand_sk INT AUTO_INCREMENT PRIMARY KEY,
  brand_name VARCHAR(255) NOT NULL,
  UNIQUE KEY uq_dim_brand_name (brand_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE dim_category (
  category_sk INT AUTO_INCREMENT PRIMARY KEY,
  category_code VARCHAR(255) NOT NULL,
  category_name_fr VARCHAR(512) NULL,
  level INT NULL,
  parent_category_code VARCHAR(255) NULL,
  UNIQUE KEY uq_dim_category_code (category_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE dim_product (
  product_sk INT AUTO_INCREMENT PRIMARY KEY,
  code VARCHAR(64) NOT NULL,
  product_name VARCHAR(512) NULL,
  brand_name VARCHAR(255) NULL,
  primary_category_code VARCHAR(255) NULL,
  effective_from DATE NULL,
  effective_to DATE NULL,
  is_current INT NOT NULL DEFAULT 1,
  attr_hash CHAR(32) NULL,
  KEY idx_dim_product_code (code),
  KEY idx_dim_product_brand (brand_name),
  KEY idx_dim_product_category (primary_category_code),
  KEY idx_dim_product_code_current (code, is_current)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE fact_nutrition_snapshot (
  fact_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  product_sk INT NOT NULL,
  time_sk INT NOT NULL,
  energy_kcal_100g DOUBLE NULL,
  fat_100g DOUBLE NULL,
  saturated_fat_100g DOUBLE NULL,
  sugars_100g DOUBLE NULL,
  salt_100g DOUBLE NULL,
  proteins_100g DOUBLE NULL,
  fiber_100g DOUBLE NULL,
  sodium_100g DOUBLE NULL,
  nutriscore_grade VARCHAR(32) NULL,
  nova_group INT NULL,
  completeness_score DOUBLE NULL,
  quality_issues_json JSON NULL,
  UNIQUE KEY uq_fact_product_time (product_sk, time_sk),
  KEY idx_fact_time (time_sk),
  CONSTRAINT fk_fact_product
    FOREIGN KEY (product_sk) REFERENCES dim_product(product_sk)
    ON DELETE CASCADE ON UPDATE CASCADE,
  CONSTRAINT fk_fact_time
    FOREIGN KEY (time_sk) REFERENCES dim_time(time_sk)
    ON DELETE CASCADE ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
