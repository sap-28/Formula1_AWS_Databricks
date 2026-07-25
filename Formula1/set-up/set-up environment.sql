-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Set-up Envirnoment

-- COMMAND ----------

select current_metastore();

-- COMMAND ----------

show catalogs;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Create the catalog

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS formula1
MANAGED LOCATION 's3://formula1-files-bucket/'
COMMENT 'Catalog for Formula1 project';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Create the four schemas

-- COMMAND ----------

-- Landing: no managed location, just holds incoming files
CREATE SCHEMA IF NOT EXISTS formula1.landing;

-- Bronze, silver, gold: managed locations point to their S3 sub-folders
CREATE SCHEMA IF NOT EXISTS formula1.bronze
MANAGED LOCATION 's3://formula1-files-bucket/bronze/';

CREATE SCHEMA IF NOT EXISTS formula1.silver
MANAGED LOCATION 's3://formula1-files-bucket/silver/';

CREATE SCHEMA IF NOT EXISTS formula1.gold
MANAGED LOCATION 's3://formula1-files-bucket/gold/';


-- COMMAND ----------

SELECT current_catalog();
USE CATALOG formula1;
SHOW SCHEMAS;

-- COMMAND ----------

SHOW CATALOGS

-- COMMAND ----------

SELECT current_user() AS current_user

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Create External Location

-- COMMAND ----------

CREATE EXTERNAL VOLUME formula1.landing.files
LOCATION 's3://formula1-files-bucket/landing/'
COMMENT 'Volume for incoming Formula1 data files';

-- COMMAND ----------


