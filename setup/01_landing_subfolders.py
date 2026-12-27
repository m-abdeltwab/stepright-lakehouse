# Databricks notebook source
# MAGIC %md
# MAGIC #### Action-1: Create Empty Landing Subfolders

# COMMAND ----------

dbutils.widgets.text("catalog", "dev", "Catalog")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog, "Widget 'catalog' must be non-empty!"

landing_root = f"/Volumes/{catalog}/landing/raw"

subfolders = [
    "orders_cdc",
    "order_items_cdc",
    "customers_cdc",
    "products",
    "categories",
    "clickstream",
    "inventory",
]

for folder in subfolders:
    dbutils.fs.mkdirs(f"{landing_root}/{folder}")
    print(f"Created: {landing_root}/{folder}")

# COMMAND ----------

entries = dbutils.fs.ls(landing_root)
display(entries)

found = {entry.name.rstrip("/") for entry in entries}
missing = set(subfolders) - found
assert not missing, f"Missing expected landing subfolders: {sorted(missing)}"
print(f"Verified all {len(subfolders)} folders under {landing_root}")
