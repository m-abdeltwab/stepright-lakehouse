catalog = "dev"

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


entries = dbutils.fs.ls(landing_root)
display(entries)