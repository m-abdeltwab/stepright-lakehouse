# Databricks notebook source
# MAGIC %md
# MAGIC #### Action-2: Parameterized Data Loader (`staging` -> `raw`)
# MAGIC Copies one staged batch from `/Volumes/<catalog>/landing/staging/batch_<n>` into
# MAGIC `/Volumes/<catalog>/landing/raw/<source>` and verifies row counts across all 7 sources.

# COMMAND ----------

dbutils.widgets.text("catalog", "dev", "Catalog")
dbutils.widgets.text("batch", "0", "Batch number")

catalog = dbutils.widgets.get("catalog").strip()
batch_num = dbutils.widgets.get("batch").strip()

assert catalog, "Widget 'catalog' must be non-empty!"
assert batch_num, "Widget 'batch' must be non-empty!"

staging_root = f"/Volumes/{catalog}/landing/staging/batch_{batch_num}"
landing_root = f"/Volumes/{catalog}/landing/raw"

print(f"Loading batch_{batch_num}: {staging_root} -> {landing_root}")

# COMMAND ----------

SOURCES = [
    ("orders_cdc", "json"),
    ("order_items_cdc", "json"),
    ("customers_cdc", "json"),
    ("products", "csv"),
    ("categories", "csv"),
    ("clickstream", "json"),
    ("inventory", "csv"),
]


def path_exists(path: str) -> bool:
    """Safely check if a Volume directory exists (dbutils.fs has no .exists())."""
    try:
        dbutils.fs.ls(path)
        return True
    except Exception:
        return False


for folder, _ in SOURCES:
    src = f"{staging_root}/{folder}"
    dst = f"{landing_root}/{folder}"
    if path_exists(src):
        dbutils.fs.cp(src, dst, recurse=True)
        print(f"[COPIED]  {src} -> {dst}")
    else:
        print(f"[SKIPPED] {folder} — nothing staged for batch_{batch_num} (normal for quiet sources like categories).")

# COMMAND ----------

# Verification & Day-1 End-to-End Health Check
results = []
for folder, fmt in SOURCES:
    path = f"{landing_root}/{folder}"
    try:
        reader = spark.read.option("header", "true") if fmt == "csv" else spark.read
        row_count = reader.format(fmt).load(path).count()
    except Exception as exc:
        print(f"[WARN] Could not read {path}: {exc}")
        row_count = 0
    results.append((folder, fmt, row_count))

summary_df = spark.createDataFrame(results, ["source", "format", "row_count"])
display(summary_df)

if batch_num == "0":
    empty_sources = [src for src, _, cnt in results if cnt == 0]
    assert not empty_sources, f"batch_0 must populate all 7 sources! Empty: {empty_sources}"
    print(f"SUCCESS: All {len(SOURCES)} sources verified non-zero in {landing_root}!")
