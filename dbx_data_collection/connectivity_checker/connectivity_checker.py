# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks System Tables Connectivity Checker
# MAGIC
# MAGIC This notebook verifies access to all Databricks system tables required by the
# MAGIC Unravel Data Collector. It reports which tables are accessible, their row counts,
# MAGIC and any permission/access issues.

# COMMAND ----------

dbutils.widgets.text("sourcecatalogname", "system", "System Table Catalog")
dbutils.widgets.text("sourcecatalogschema", "", "System Table Schema")

sourcecatalogname = dbutils.widgets.get("sourcecatalogname") or "system"
sourcecatalogschema = dbutils.widgets.get("sourcecatalogschema") or "tables"

print(f"Checking connectivity for catalog: {sourcecatalogname}")
print(f"Schema override (if any): {sourcecatalogschema}")

# COMMAND ----------

tables = {
    "jobs":                 f"{sourcecatalogname}.lakeflow.jobs",
    "job_tasks":            f"{sourcecatalogname}.lakeflow.job_tasks",
    "job_task_run_timeline":f"{sourcecatalogname}.lakeflow.job_task_run_timeline",
    "job_run_timeline":     f"{sourcecatalogname}.lakeflow.job_run_timeline",
    "clusters":             f"{sourcecatalogname}.compute.clusters",
    "node_types":           f"{sourcecatalogname}.compute.node_types",
    "node_timeline":        f"{sourcecatalogname}.compute.node_timeline",
    "warehouses":           f"{sourcecatalogname}.compute.warehouses",
    "warehouse_events":     f"{sourcecatalogname}.compute.warehouse_events",
    "table_lineage":        f"{sourcecatalogname}.access.table_lineage",
    "column_lineage":       f"{sourcecatalogname}.access.column_lineage",
    "workspaces_latest":    f"{sourcecatalogname}.access.workspaces_latest",
    "usage":                f"{sourcecatalogname}.billing.usage",
    "list_prices":          f"{sourcecatalogname}.billing.list_prices",
    "history":              f"{sourcecatalogname}.query.history",
}

# COMMAND ----------

results = []

for name, full_table_path in tables.items():
    status = "UNKNOWN"
    row_count = None
    error_msg = None
    try:
        df = spark.sql(f"SELECT * FROM {full_table_path} LIMIT 1")
        # Force execution to confirm access
        row_count = spark.sql(f"SELECT COUNT(*) AS cnt FROM {full_table_path}").collect()[0]["cnt"]
        status = "OK"
    except Exception as e:
        error_msg = str(e)
        if "PERMISSION_DENIED" in error_msg or "permission" in error_msg.lower():
            status = "PERMISSION_DENIED"
        elif "TABLE_OR_VIEW_NOT_FOUND" in error_msg or "not found" in error_msg.lower():
            status = "NOT_FOUND"
        else:
            status = "ERROR"

    results.append({
        "table_key":   name,
        "full_path":   full_table_path,
        "status":      status,
        "row_count":   row_count,
        "error":       error_msg,
    })

# COMMAND ----------

# MAGIC %md ## Results Summary

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, LongType
from pyspark.sql import Row

schema = StructType([
    StructField("table_key",  StringType(), False),
    StructField("full_path",  StringType(), False),
    StructField("status",     StringType(), False),
    StructField("row_count",  LongType(),   True),
    StructField("error",      StringType(), True),
])

rows = [Row(**r) for r in results]
results_df = spark.createDataFrame(rows, schema)
display(results_df.orderBy("status", "table_key"))

# COMMAND ----------

# Print a plain-text summary for quick scanning
ok      = [r for r in results if r["status"] == "OK"]
failed  = [r for r in results if r["status"] != "OK"]

print(f"\n{'='*60}")
print(f"  CONNECTIVITY CHECK SUMMARY")
print(f"{'='*60}")
print(f"  Accessible  : {len(ok)}/{len(results)}")
print(f"  Inaccessible: {len(failed)}/{len(results)}")
print(f"{'='*60}")

if ok:
    print("\n[ACCESSIBLE TABLES]")
    for r in ok:
        print(f"  OK  {r['table_key']:<30} rows={r['row_count']:,}")

if failed:
    print("\n[INACCESSIBLE TABLES]")
    for r in failed:
        print(f"  {r['status']:<20} {r['table_key']:<30} {r['error'][:120] if r['error'] else ''}")

print(f"\n{'='*60}")

if failed:
    raise Exception(
        f"Connectivity check failed for {len(failed)} table(s): "
        + ", ".join(r["table_key"] for r in failed)
    )
else:
    print("All system tables are accessible. Data collection can proceed.")
