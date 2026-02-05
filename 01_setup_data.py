# Databricks notebook source
# MAGIC %md
# MAGIC # TPC-H Data Setup for Metric View Interop Demo
# MAGIC 
# MAGIC This notebook copies TPC-H sample data to `tefi.metric_view_interop` schema with liquid clustering enabled on primary keys.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

CATALOG = "tefi"
SCHEMA = "metric_view_interop"
SOURCE_CATALOG = "samples"
SOURCE_SCHEMA = "tpch"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Schema

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"Schema {CATALOG}.{SCHEMA} ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table Definitions
# MAGIC 
# MAGIC | Table | Primary Key(s) | Description |
# MAGIC |-------|---------------|-------------|
# MAGIC | nation | n_nationkey | Countries |
# MAGIC | orders | o_orderkey | Customer orders |
# MAGIC | part | p_partkey | Product parts |
# MAGIC | supplier | s_suppkey | Part suppliers |
# MAGIC | lineitem | l_orderkey, l_linenumber | Order line items (fact) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Copy Tables with Liquid Clustering

# COMMAND ----------

# Define tables with their primary keys for liquid clustering
tables = [
    ("nation", ["n_nationkey"]),
    ("supplier", ["s_suppkey"]),
    ("orders", ["o_orderkey"]),
    ("part", ["p_partkey"]),
    ("lineitem", ["l_orderkey", "l_linenumber"]),
]

# COMMAND ----------

for table_name, cluster_keys in tables:
    cluster_by = ", ".join(cluster_keys)
    
    sql = f"""
        CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.{table_name}
        CLUSTER BY ({cluster_by})
        AS SELECT * FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.{table_name}
    """
    
    print(f"Creating {table_name} with CLUSTER BY ({cluster_by})...")
    spark.sql(sql)
    
    # Get row count for verification
    count = spark.table(f"{CATALOG}.{SCHEMA}.{table_name}").count()
    print(f"  ✓ {table_name}: {count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Tables

# COMMAND ----------

print(f"\nTables in {CATALOG}.{SCHEMA}:")
print("-" * 50)

for table_name, cluster_keys in tables:
    full_name = f"{CATALOG}.{SCHEMA}.{table_name}"
    count = spark.table(full_name).count()
    print(f"  {table_name}: {count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done!
# MAGIC 
# MAGIC The following tables are now available with liquid clustering:
# MAGIC - `tefi.metric_view_interop.nation`
# MAGIC - `tefi.metric_view_interop.supplier`
# MAGIC - `tefi.metric_view_interop.orders`
# MAGIC - `tefi.metric_view_interop.part`
# MAGIC - `tefi.metric_view_interop.lineitem`
