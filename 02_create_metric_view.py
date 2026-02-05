# Databricks notebook source
# MAGIC %md
# MAGIC # Metric View Setup
# MAGIC 
# MAGIC This notebook creates a metric view showcasing the complete feature set of Databricks metric views (excluding window measures).
# MAGIC 
# MAGIC ## Features Demonstrated
# MAGIC 
# MAGIC 1. **Version 1.1 Specification** - Latest YAML spec with semantic metadata support
# MAGIC 2. **Star Schema Joins** - Direct joins from lineitem to: orders, part, supplier
# MAGIC 3. **Snowflake Schema Join** - supplier -> nation (multi-hop join)
# MAGIC 4. **Global Filter** - Filter to orders from 1995 onwards
# MAGIC 5. **Dimensions** - With display names, synonyms, format specs, comments
# MAGIC 6. **Measures** - Various aggregations, measure-level filters, formatting

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

CATALOG = "tefi"
SCHEMA = "metric_view_interop"
METRIC_VIEW_NAME = "lineitem_metrics"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Metric View
# MAGIC 
# MAGIC The metric view uses lineitem as the fact table with:
# MAGIC - **Star joins**: orders, part, supplier
# MAGIC - **Snowflake join**: supplier -> nation

# COMMAND ----------

metric_view_sql = f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.{METRIC_VIEW_NAME}
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "TPC-H Line Item Analytics - Demonstrates metric view features including star/snowflake joins, semantic metadata, and measure filters"

source: {CATALOG}.{SCHEMA}.lineitem

joins:
  # Orders - star schema join
  - name: orders
    source: {CATALOG}.{SCHEMA}.orders
    'on': source.l_orderkey = orders.o_orderkey
  
  # Part - star schema join
  - name: part
    source: {CATALOG}.{SCHEMA}.part
    'on': source.l_partkey = part.p_partkey
  
  # Supplier with nested Nation - snowflake schema join
  - name: supplier
    source: {CATALOG}.{SCHEMA}.supplier
    'on': source.l_suppkey = supplier.s_suppkey
    joins:
      - name: nation
        source: {CATALOG}.{SCHEMA}.nation
        'on': supplier.s_nationkey = nation.n_nationkey

filter: orders.o_orderdate >= '1995-01-01'

dimensions:
  # Date dimensions with formatting
  - name: ship_date
    expr: l_shipdate
    display_name: "Ship Date"
    comment: "Date when the line item was shipped"
    format:
      type: date
      date_format: year_month_day
      leading_zeros: true
    synonyms:
      - "shipping date"
      - "date shipped"
  
  - name: ship_month
    expr: DATE_TRUNC('MONTH', l_shipdate)
    display_name: "Ship Month"
    comment: "Month when the line item was shipped (truncated)"
    format:
      type: date
      date_format: locale_short_month
    synonyms:
      - "shipping month"
      - "month shipped"
  
  - name: ship_year
    expr: DATE_TRUNC('YEAR', l_shipdate)
    display_name: "Ship Year"
    comment: "Year when the line item was shipped"
  
  # Simple column dimensions
  - name: ship_mode
    expr: l_shipmode
    display_name: "Ship Mode"
    comment: "Shipping method used"
    synonyms:
      - "shipping method"
      - "delivery mode"
  
  # CASE expression dimension
  - name: return_flag
    expr: |
      CASE 
        WHEN l_returnflag = 'R' THEN 'Returned'
        WHEN l_returnflag = 'A' THEN 'Accepted'
        WHEN l_returnflag = 'N' THEN 'None'
        ELSE l_returnflag
      END
    display_name: "Return Status"
    comment: "Whether the item was returned, accepted, or none"
    synonyms:
      - "return status"
      - "returned"
  
  - name: line_status
    expr: |
      CASE 
        WHEN l_linestatus = 'O' THEN 'Open'
        WHEN l_linestatus = 'F' THEN 'Fulfilled'
        ELSE l_linestatus
      END
    display_name: "Line Status"
    comment: "Status of the line item (Open or Fulfilled)"
  
  # Dimensions from orders join
  - name: order_status
    expr: |
      CASE 
        WHEN orders.o_orderstatus = 'O' THEN 'Open'
        WHEN orders.o_orderstatus = 'P' THEN 'Processing'
        WHEN orders.o_orderstatus = 'F' THEN 'Fulfilled'
        ELSE orders.o_orderstatus
      END
    display_name: "Order Status"
    comment: "Status of the parent order"
    synonyms:
      - "status"
  
  - name: order_priority
    expr: orders.o_orderpriority
    display_name: "Order Priority"
    comment: "Priority level of the order (1-URGENT to 5-LOW)"
    synonyms:
      - "priority"
  
  - name: order_date
    expr: orders.o_orderdate
    display_name: "Order Date"
    comment: "Date when the order was placed"
    format:
      type: date
      date_format: year_month_day
  
  # Dimensions from part join
  - name: part_name
    expr: part.p_name
    display_name: "Part Name"
    comment: "Name of the product part"
    synonyms:
      - "product name"
      - "item name"
  
  - name: part_type
    expr: part.p_type
    display_name: "Part Type"
    comment: "Type/category of the part"
    synonyms:
      - "product type"
      - "category"
  
  - name: part_brand
    expr: part.p_brand
    display_name: "Part Brand"
    comment: "Brand of the part"
    synonyms:
      - "brand"
  
  # Dimensions from supplier join
  - name: supplier_name
    expr: supplier.s_name
    display_name: "Supplier Name"
    comment: "Name of the supplier"
    synonyms:
      - "vendor"
      - "supplier"
  
  # Dimension from snowflake join (supplier -> nation)
  - name: supplier_nation
    expr: supplier.nation.n_name
    display_name: "Supplier Nation"
    comment: "Country where the supplier is located"
    synonyms:
      - "supplier country"
      - "nation"
      - "country"

measures:
  # Basic aggregations with formatting
  - name: total_revenue
    expr: SUM(l_extendedprice)
    display_name: "Total Revenue"
    comment: "Sum of extended prices for all line items"
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
      abbreviation: compact
    synonyms:
      - "revenue"
      - "sales"
      - "total sales"
  
  - name: total_quantity
    expr: SUM(l_quantity)
    display_name: "Total Quantity"
    comment: "Sum of quantities ordered"
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
      hide_group_separator: false
    synonyms:
      - "quantity"
      - "units"
      - "volume"
  
  - name: line_count
    expr: COUNT(1)
    display_name: "Line Count"
    comment: "Number of line items"
    format:
      type: number
      abbreviation: compact
    synonyms:
      - "count"
      - "number of items"
  
  # Ratio measure
  - name: avg_unit_price
    expr: SUM(l_extendedprice) / SUM(l_quantity)
    display_name: "Avg Unit Price"
    comment: "Average price per unit (revenue / quantity)"
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - "average price"
      - "price per unit"
  
  # COUNT DISTINCT measures
  - name: unique_orders
    expr: COUNT(DISTINCT l_orderkey)
    display_name: "Unique Orders"
    comment: "Number of distinct orders"
    format:
      type: number
      abbreviation: compact
    synonyms:
      - "order count"
      - "distinct orders"
  
  - name: unique_suppliers
    expr: COUNT(DISTINCT l_suppkey)
    display_name: "Unique Suppliers"
    comment: "Number of distinct suppliers"
    format:
      type: number
    synonyms:
      - "supplier count"
  
  - name: unique_parts
    expr: COUNT(DISTINCT l_partkey)
    display_name: "Unique Parts"
    comment: "Number of distinct parts"
    format:
      type: number
  
  # Measure with FILTER clause
  - name: returned_revenue
    expr: SUM(l_extendedprice) FILTER (WHERE l_returnflag = 'R')
    display_name: "Returned Revenue"
    comment: "Revenue from returned items only"
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
      abbreviation: compact
    synonyms:
      - "returns"
      - "returned amount"
  
  # Discount and tax measures
  - name: discount_amount
    expr: SUM(l_extendedprice * l_discount)
    display_name: "Discount Amount"
    comment: "Total discount amount applied"
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - "discounts"
      - "total discount"
  
  - name: tax_amount
    expr: SUM(l_extendedprice * l_tax)
    display_name: "Tax Amount"
    comment: "Total tax amount"
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - "taxes"
      - "total tax"
  
  # Net revenue calculation
  - name: net_revenue
    expr: SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax))
    display_name: "Net Revenue"
    comment: "Revenue after discount and with tax"
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
      abbreviation: compact
    synonyms:
      - "net sales"
      - "net amount"
  
  # Percentage measure (must be 0-1 for proper formatting)
  - name: return_rate
    expr: COUNT(1) FILTER (WHERE l_returnflag = 'R') / COUNT(1)
    display_name: "Return Rate"
    comment: "Percentage of line items that were returned"
    format:
      type: percentage
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - "return percentage"
      - "returns ratio"
  
  # Average discount rate
  - name: avg_discount_rate
    expr: AVG(l_discount)
    display_name: "Avg Discount Rate"
    comment: "Average discount rate applied"
    format:
      type: percentage
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - "average discount"
      - "discount rate"
$$
"""

# COMMAND ----------

print("Creating metric view...")
spark.sql(metric_view_sql)
print(f"✓ Metric view {CATALOG}.{SCHEMA}.{METRIC_VIEW_NAME} created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Metric View

# COMMAND ----------

# MAGIC %md
# MAGIC ### View Definition

# COMMAND ----------

# Show the metric view definition
display(spark.sql(f"DESCRIBE TABLE EXTENDED {CATALOG}.{SCHEMA}.{METRIC_VIEW_NAME}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test Query - Basic Aggregation

# COMMAND ----------

display(spark.sql(f"""
SELECT 
    total_revenue,
    total_quantity,
    line_count,
    unique_orders,
    avg_unit_price,
    return_rate
FROM {CATALOG}.{SCHEMA}.{METRIC_VIEW_NAME}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test Query - Group by Dimension

# COMMAND ----------

display(spark.sql(f"""
SELECT 
    supplier_nation,
    total_revenue,
    total_quantity,
    unique_suppliers
FROM {CATALOG}.{SCHEMA}.{METRIC_VIEW_NAME}
GROUP BY supplier_nation
ORDER BY total_revenue DESC
LIMIT 10
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Test Query - Multiple Dimensions

# COMMAND ----------

display(spark.sql(f"""
SELECT 
    ship_month,
    ship_mode,
    total_revenue,
    line_count,
    avg_unit_price
FROM {CATALOG}.{SCHEMA}.{METRIC_VIEW_NAME}
GROUP BY ship_month, ship_mode
ORDER BY ship_month, total_revenue DESC
LIMIT 20
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done!
# MAGIC 
# MAGIC The metric view `tefi.metric_view_interop.lineitem_metrics` is now available with:
# MAGIC 
# MAGIC **Dimensions:**
# MAGIC - ship_date, ship_month, ship_year
# MAGIC - ship_mode, return_flag, line_status
# MAGIC - order_status, order_priority, order_date
# MAGIC - part_name, part_type, part_brand
# MAGIC - supplier_name, supplier_nation
# MAGIC 
# MAGIC **Measures:**
# MAGIC - total_revenue, total_quantity, line_count
# MAGIC - avg_unit_price, unique_orders, unique_suppliers, unique_parts
# MAGIC - returned_revenue, discount_amount, tax_amount, net_revenue
# MAGIC - return_rate, avg_discount_rate
