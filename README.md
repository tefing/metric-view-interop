# Metric View Interoperability Demo

This repository demonstrates the interoperability of Databricks Metric Views with various Databricks tools including AI/BI Dashboards.

## Overview

Metric Views provide a semantic layer on top of your data, defining reusable dimensions and measures with rich metadata. This demo showcases:

- **Star and Snowflake Schema Joins** - Multi-table joins in metric views
- **Semantic Metadata** - Display names, synonyms, format specs, and comments
- **Measure Features** - Aggregations, FILTER clauses, ratios, and percentages
- **Dashboard Integration** - Consuming metric views from AI/BI Dashboards

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    AI/BI Dashboard                          │
│         (Line Item Analytics Dashboard)                     │
└─────────────────────────┬───────────────────────────────────┘
                          │ MEASURE() queries
                          ▼
┌─────────────────────────────────────────────────────────────┐
│                     Metric View                             │
│              (lineitem_metrics)                             │
│  • 15 Dimensions with semantic metadata                     │
│  • 14 Measures with formatting                              │
└─────────────────────────┬───────────────────────────────────┘
                          │ Joins
                          ▼
┌─────────────────────────────────────────────────────────────┐
│                   Source Tables                             │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐    │
│  │ lineitem │──│  orders  │  │   part   │  │ supplier │    │
│  │  (fact)  │  └──────────┘  └──────────┘  └────┬─────┘    │
│  └──────────┘                                    │          │
│                                           ┌──────▼─────┐    │
│                                           │   nation   │    │
│                                           │(snowflake) │    │
│                                           └────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

## Notebooks

Run the notebooks in order:

### 1. `01_setup_data.py` - Data Setup

Creates the schema and copies TPC-H sample data with liquid clustering:

| Table | Primary Key(s) | Rows |
|-------|---------------|------|
| nation | n_nationkey | 25 |
| supplier | s_suppkey | 50K |
| orders | o_orderkey | 7.5M |
| part | p_partkey | 1M |
| lineitem | l_orderkey, l_linenumber | 30M |

### 2. `02_create_metric_view.py` - Metric View

Creates `tefi.metric_view_interop.lineitem_metrics` with:

**Joins:**
- Star schema: orders, part, supplier
- Snowflake schema: supplier → nation

**Dimensions (15):**
- Date: ship_date, ship_month, ship_year, order_date
- Categorical: ship_mode, return_flag, line_status, order_status, order_priority
- From joins: part_name, part_type, part_brand, supplier_name, supplier_nation

**Measures (14):**
- Aggregations: total_revenue, total_quantity, line_count
- Ratios: avg_unit_price, return_rate, avg_discount_rate
- Distinct counts: unique_orders, unique_suppliers, unique_parts
- Filtered: returned_revenue
- Financial: discount_amount, tax_amount, net_revenue

### 3. `03_create_dashboard.py` - Dashboard

Creates an AI/BI Dashboard with:
- 3 KPI counters
- Line chart (revenue trend)
- Bar chart (top nations)
- Pie chart (ship modes)
- Table (top suppliers)
- Global filter (ship mode)

## Querying Metric Views

When querying metric views, wrap measures in the `MEASURE()` function:

```sql
-- Basic aggregation
SELECT 
    MEASURE(total_revenue) as total_revenue,
    MEASURE(line_count) as line_count
FROM tefi.metric_view_interop.lineitem_metrics

-- Group by dimension
SELECT 
    supplier_nation,
    MEASURE(total_revenue) as total_revenue
FROM tefi.metric_view_interop.lineitem_metrics
GROUP BY supplier_nation
ORDER BY total_revenue DESC
```

## Key Features Demonstrated

### Snowflake Join Reference
For nested joins, reference columns using parent.child.column notation:
```yaml
dimensions:
  - name: supplier_nation
    expr: supplier.nation.n_name  # Not just nation.n_name
```

### Semantic Metadata
```yaml
measures:
  - name: total_revenue
    expr: SUM(l_extendedprice)
    display_name: "Total Revenue"
    comment: "Sum of extended prices"
    format:
      type: currency
      currency_code: USD
      abbreviation: compact
    synonyms:
      - "revenue"
      - "sales"
```

### Measure-Level Filters
```yaml
measures:
  - name: returned_revenue
    expr: SUM(l_extendedprice) FILTER (WHERE l_returnflag = 'R')
```

## Requirements

- Databricks Runtime 17.2+
- Access to `samples.tpch` catalog
- SQL warehouse or cluster with appropriate permissions

## License

This is a demo project for educational purposes.
