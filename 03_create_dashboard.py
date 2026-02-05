# Databricks notebook source
# MAGIC %md
# MAGIC # AI/BI Dashboard for Metric View
# MAGIC 
# MAGIC This notebook creates an AI/BI dashboard that consumes the metric view, showcasing metric view interoperability with Databricks visualization tools.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

import json

CATALOG = "tefi"
SCHEMA = "metric_view_interop"
METRIC_VIEW = f"{CATALOG}.{SCHEMA}.lineitem_metrics"
DASHBOARD_NAME = "Line Item Analytics"
DASHBOARD_PATH = "/Workspace/Users/tobias.efinger@databricks.com/dashboards"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Get Warehouse ID

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

# Get the best available warehouse
warehouses = list(w.warehouses.list())
running_warehouses = [wh for wh in warehouses if wh.state.value == "RUNNING"]

if running_warehouses:
    # Prefer smaller warehouses
    warehouse = min(running_warehouses, key=lambda x: x.cluster_size or "")
else:
    # Use any available warehouse
    warehouse = warehouses[0] if warehouses else None

if warehouse:
    WAREHOUSE_ID = warehouse.id
    print(f"Using warehouse: {warehouse.name} ({WAREHOUSE_ID})")
else:
    raise Exception("No SQL warehouses available")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Test Dataset Queries
# MAGIC 
# MAGIC **CRITICAL**: Test all queries before building the dashboard!

# COMMAND ----------

# MAGIC %md
# MAGIC ### KPI Summary Query

# COMMAND ----------

kpi_query = f"""
SELECT 
    MEASURE(total_revenue) as total_revenue,
    MEASURE(total_quantity) as total_quantity,
    MEASURE(line_count) as line_count
FROM {METRIC_VIEW}
"""
display(spark.sql(kpi_query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revenue by Ship Month Query

# COMMAND ----------

by_month_query = f"""
SELECT 
    ship_month,
    MEASURE(total_revenue) as total_revenue
FROM {METRIC_VIEW}
GROUP BY ship_month
ORDER BY ship_month
"""
display(spark.sql(by_month_query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revenue by Nation Query

# COMMAND ----------

by_nation_query = f"""
SELECT 
    supplier_nation,
    MEASURE(total_revenue) as total_revenue
FROM {METRIC_VIEW}
GROUP BY supplier_nation
ORDER BY total_revenue DESC
LIMIT 10
"""
display(spark.sql(by_nation_query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revenue by Ship Mode Query

# COMMAND ----------

by_ship_mode_query = f"""
SELECT 
    ship_mode,
    MEASURE(total_revenue) as total_revenue
FROM {METRIC_VIEW}
GROUP BY ship_mode
ORDER BY total_revenue DESC
"""
display(spark.sql(by_ship_mode_query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Top Suppliers Query

# COMMAND ----------

top_suppliers_query = f"""
SELECT 
    supplier_name,
    supplier_nation,
    MEASURE(total_revenue) as total_revenue,
    MEASURE(total_quantity) as total_quantity,
    MEASURE(line_count) as line_count
FROM {METRIC_VIEW}
GROUP BY supplier_name, supplier_nation
ORDER BY total_revenue DESC
LIMIT 20
"""
display(spark.sql(top_suppliers_query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Build Dashboard JSON

# COMMAND ----------

dashboard = {
    "datasets": [
        {
            "name": "kpi_summary",
            "displayName": "KPI Summary",
            "queryLines": [
                f"SELECT MEASURE(total_revenue) as total_revenue, MEASURE(total_quantity) as total_quantity, MEASURE(line_count) as line_count FROM {METRIC_VIEW}"
            ]
        },
        {
            "name": "by_month",
            "displayName": "Revenue by Month",
            "queryLines": [
                f"SELECT ship_month, MEASURE(total_revenue) as total_revenue FROM {METRIC_VIEW} ",
                "GROUP BY ship_month ORDER BY ship_month"
            ]
        },
        {
            "name": "by_nation",
            "displayName": "Revenue by Nation",
            "queryLines": [
                f"SELECT supplier_nation, MEASURE(total_revenue) as total_revenue FROM {METRIC_VIEW} ",
                "GROUP BY supplier_nation ORDER BY total_revenue DESC LIMIT 10"
            ]
        },
        {
            "name": "by_ship_mode",
            "displayName": "Revenue by Ship Mode",
            "queryLines": [
                f"SELECT ship_mode, MEASURE(total_revenue) as total_revenue FROM {METRIC_VIEW} ",
                "GROUP BY ship_mode ORDER BY total_revenue DESC"
            ]
        },
        {
            "name": "top_suppliers",
            "displayName": "Top Suppliers",
            "queryLines": [
                f"SELECT supplier_name, supplier_nation, MEASURE(total_revenue) as total_revenue, MEASURE(total_quantity) as total_quantity, MEASURE(line_count) as line_count FROM {METRIC_VIEW} ",
                "GROUP BY supplier_name, supplier_nation ORDER BY total_revenue DESC LIMIT 20"
            ]
        }
    ],
    "pages": [
        {
            "name": "overview",
            "displayName": "Line Item Analytics",
            "pageType": "PAGE_TYPE_CANVAS",
            "layout": [
                # Title
                {
                    "widget": {
                        "name": "title",
                        "multilineTextboxSpec": {
                            "lines": ["## Line Item Analytics Dashboard"]
                        }
                    },
                    "position": {"x": 0, "y": 0, "width": 6, "height": 1}
                },
                # Subtitle
                {
                    "widget": {
                        "name": "subtitle",
                        "multilineTextboxSpec": {
                            "lines": ["Powered by Databricks Metric Views - TPC-H Data"]
                        }
                    },
                    "position": {"x": 0, "y": 1, "width": 6, "height": 1}
                },
                # KPI: Total Revenue
                {
                    "widget": {
                        "name": "total-revenue",
                        "queries": [{
                            "name": "main_query",
                            "query": {
                                "datasetName": "kpi_summary",
                                "fields": [{"name": "total_revenue", "expression": "`total_revenue`"}],
                                "disaggregated": True
                            }
                        }],
                        "spec": {
                            "version": 2,
                            "widgetType": "counter",
                            "encodings": {
                                "value": {"fieldName": "total_revenue", "displayName": "Total Revenue"}
                            },
                            "frame": {"showTitle": True, "title": "Total Revenue"}
                        }
                    },
                    "position": {"x": 0, "y": 2, "width": 2, "height": 3}
                },
                # KPI: Total Quantity
                {
                    "widget": {
                        "name": "total-quantity",
                        "queries": [{
                            "name": "main_query",
                            "query": {
                                "datasetName": "kpi_summary",
                                "fields": [{"name": "total_quantity", "expression": "`total_quantity`"}],
                                "disaggregated": True
                            }
                        }],
                        "spec": {
                            "version": 2,
                            "widgetType": "counter",
                            "encodings": {
                                "value": {"fieldName": "total_quantity", "displayName": "Total Quantity"}
                            },
                            "frame": {"showTitle": True, "title": "Total Quantity"}
                        }
                    },
                    "position": {"x": 2, "y": 2, "width": 2, "height": 3}
                },
                # KPI: Line Count
                {
                    "widget": {
                        "name": "line-count",
                        "queries": [{
                            "name": "main_query",
                            "query": {
                                "datasetName": "kpi_summary",
                                "fields": [{"name": "line_count", "expression": "`line_count`"}],
                                "disaggregated": True
                            }
                        }],
                        "spec": {
                            "version": 2,
                            "widgetType": "counter",
                            "encodings": {
                                "value": {"fieldName": "line_count", "displayName": "Line Count"}
                            },
                            "frame": {"showTitle": True, "title": "Line Count"}
                        }
                    },
                    "position": {"x": 4, "y": 2, "width": 2, "height": 3}
                },
                # Section header: Trends
                {
                    "widget": {
                        "name": "trends-header",
                        "multilineTextboxSpec": {
                            "lines": ["### Trends"]
                        }
                    },
                    "position": {"x": 0, "y": 5, "width": 6, "height": 1}
                },
                # Line chart: Revenue by Month
                {
                    "widget": {
                        "name": "revenue-by-month",
                        "queries": [{
                            "name": "main_query",
                            "query": {
                                "datasetName": "by_month",
                                "fields": [
                                    {"name": "ship_month", "expression": "`ship_month`"},
                                    {"name": "total_revenue", "expression": "`total_revenue`"}
                                ],
                                "disaggregated": True
                            }
                        }],
                        "spec": {
                            "version": 3,
                            "widgetType": "line",
                            "encodings": {
                                "x": {"fieldName": "ship_month", "scale": {"type": "temporal"}, "displayName": "Ship Month"},
                                "y": {"fieldName": "total_revenue", "scale": {"type": "quantitative"}, "displayName": "Total Revenue"}
                            },
                            "frame": {"showTitle": True, "title": "Revenue Trend by Ship Month"}
                        }
                    },
                    "position": {"x": 0, "y": 6, "width": 6, "height": 5}
                },
                # Bar chart: Revenue by Nation
                {
                    "widget": {
                        "name": "revenue-by-nation",
                        "queries": [{
                            "name": "main_query",
                            "query": {
                                "datasetName": "by_nation",
                                "fields": [
                                    {"name": "supplier_nation", "expression": "`supplier_nation`"},
                                    {"name": "total_revenue", "expression": "`total_revenue`"}
                                ],
                                "disaggregated": True
                            }
                        }],
                        "spec": {
                            "version": 3,
                            "widgetType": "bar",
                            "encodings": {
                                "x": {"fieldName": "supplier_nation", "scale": {"type": "categorical"}, "displayName": "Nation"},
                                "y": {"fieldName": "total_revenue", "scale": {"type": "quantitative"}, "displayName": "Revenue"}
                            },
                            "frame": {"showTitle": True, "title": "Top 10 Nations by Revenue"}
                        }
                    },
                    "position": {"x": 0, "y": 11, "width": 3, "height": 5}
                },
                # Pie chart: Revenue by Ship Mode
                {
                    "widget": {
                        "name": "revenue-by-ship-mode",
                        "queries": [{
                            "name": "main_query",
                            "query": {
                                "datasetName": "by_ship_mode",
                                "fields": [
                                    {"name": "ship_mode", "expression": "`ship_mode`"},
                                    {"name": "total_revenue", "expression": "`total_revenue`"}
                                ],
                                "disaggregated": True
                            }
                        }],
                        "spec": {
                            "version": 3,
                            "widgetType": "pie",
                            "encodings": {
                                "angle": {"fieldName": "total_revenue", "displayName": "Revenue"},
                                "color": {"fieldName": "ship_mode", "scale": {"type": "categorical"}, "displayName": "Ship Mode"}
                            },
                            "frame": {"showTitle": True, "title": "Revenue by Ship Mode"}
                        }
                    },
                    "position": {"x": 3, "y": 11, "width": 3, "height": 5}
                },
                # Section header: Details
                {
                    "widget": {
                        "name": "details-header",
                        "multilineTextboxSpec": {
                            "lines": ["### Details"]
                        }
                    },
                    "position": {"x": 0, "y": 16, "width": 6, "height": 1}
                },
                # Table: Top Suppliers
                {
                    "widget": {
                        "name": "top-suppliers-table",
                        "queries": [{
                            "name": "main_query",
                            "query": {
                                "datasetName": "top_suppliers",
                                "fields": [
                                    {"name": "supplier_name", "expression": "`supplier_name`"},
                                    {"name": "supplier_nation", "expression": "`supplier_nation`"},
                                    {"name": "total_revenue", "expression": "`total_revenue`"},
                                    {"name": "total_quantity", "expression": "`total_quantity`"},
                                    {"name": "line_count", "expression": "`line_count`"}
                                ],
                                "disaggregated": True
                            }
                        }],
                        "spec": {
                            "version": 2,
                            "widgetType": "table",
                            "encodings": {
                                "columns": [
                                    {"fieldName": "supplier_name", "displayName": "Supplier"},
                                    {"fieldName": "supplier_nation", "displayName": "Nation"},
                                    {"fieldName": "total_revenue", "displayName": "Revenue"},
                                    {"fieldName": "total_quantity", "displayName": "Quantity"},
                                    {"fieldName": "line_count", "displayName": "Line Items"}
                                ]
                            },
                            "frame": {"showTitle": True, "title": "Top 20 Suppliers by Revenue"}
                        }
                    },
                    "position": {"x": 0, "y": 17, "width": 6, "height": 6}
                }
            ]
        },
        # Global filters page
        {
            "name": "filters",
            "displayName": "Filters",
            "pageType": "PAGE_TYPE_GLOBAL_FILTERS",
            "layout": [
                {
                    "widget": {
                        "name": "filter-ship-mode",
                        "queries": [{
                            "name": "by_ship_mode_ship_mode",
                            "query": {
                                "datasetName": "by_ship_mode",
                                "fields": [
                                    {"name": "ship_mode", "expression": "`ship_mode`"}
                                ],
                                "disaggregated": False
                            }
                        }],
                        "spec": {
                            "version": 2,
                            "widgetType": "filter-multi-select",
                            "encodings": {
                                "fields": [{
                                    "fieldName": "ship_mode",
                                    "displayName": "Ship Mode",
                                    "queryName": "by_ship_mode_ship_mode"
                                }]
                            },
                            "frame": {"showTitle": True, "title": "Ship Mode"}
                        }
                    },
                    "position": {"x": 0, "y": 0, "width": 2, "height": 2}
                }
            ]
        }
    ]
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Deploy Dashboard

# COMMAND ----------

from databricks.sdk.service.dashboards import Dashboard

# Serialize the dashboard JSON
dashboard_json = json.dumps(dashboard)

# Create or update dashboard
try:
    # Try to find existing dashboard
    existing_dashboards = list(w.lakeview.list())
    existing = next((d for d in existing_dashboards if d.display_name == DASHBOARD_NAME), None)
    
    if existing:
        # Update existing dashboard
        result = w.lakeview.update(
            dashboard_id=existing.dashboard_id,
            display_name=DASHBOARD_NAME,
            serialized_dashboard=dashboard_json,
            warehouse_id=WAREHOUSE_ID
        )
        print(f"✓ Updated existing dashboard: {DASHBOARD_NAME}")
        dashboard_id = existing.dashboard_id
    else:
        # Create new dashboard
        result = w.lakeview.create(
            display_name=DASHBOARD_NAME,
            parent_path=DASHBOARD_PATH,
            serialized_dashboard=dashboard_json,
            warehouse_id=WAREHOUSE_ID
        )
        print(f"✓ Created new dashboard: {DASHBOARD_NAME}")
        dashboard_id = result.dashboard_id
        
except Exception as e:
    print(f"Error: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Publish Dashboard

# COMMAND ----------

try:
    w.lakeview.publish(
        dashboard_id=dashboard_id,
        warehouse_id=WAREHOUSE_ID,
        embed_credentials=True
    )
    print(f"✓ Dashboard published successfully!")
except Exception as e:
    print(f"Warning: Could not publish dashboard: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dashboard URL

# COMMAND ----------

# Get workspace URL
import os
workspace_url = spark.conf.get("spark.databricks.workspaceUrl", "")
if not workspace_url:
    workspace_url = os.environ.get("DATABRICKS_HOST", "").replace("https://", "")

dashboard_url = f"https://{workspace_url}/dashboardsv3/{dashboard_id}"
print(f"\n{'='*60}")
print(f"Dashboard URL: {dashboard_url}")
print(f"{'='*60}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done!
# MAGIC 
# MAGIC The AI/BI dashboard has been created with:
# MAGIC 
# MAGIC **KPIs:**
# MAGIC - Total Revenue
# MAGIC - Total Quantity  
# MAGIC - Line Count
# MAGIC 
# MAGIC **Charts:**
# MAGIC - Revenue Trend by Ship Month (line chart)
# MAGIC - Top 10 Nations by Revenue (bar chart)
# MAGIC - Revenue by Ship Mode (pie chart)
# MAGIC 
# MAGIC **Table:**
# MAGIC - Top 20 Suppliers by Revenue
# MAGIC 
# MAGIC **Filter:**
# MAGIC - Ship Mode (global filter)
# MAGIC 
# MAGIC All data is sourced from the metric view `tefi.metric_view_interop.lineitem_metrics`, demonstrating seamless interoperability between metric views and AI/BI dashboards.
