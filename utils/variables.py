# --- Unified Path and Table Definitions ---

CATALOG_NAME = "apparel_store"

LANDING_SCHEMA = "00_landing"
BRONZE_SCHEMA = "01_bronze"
SILVER_SCHEMA = "02_silver"
GOLD_SCHEMA = "03_gold"

# Volume base paths
RAW_STREAMING_VOLUME = f"{CATALOG_NAME}.{LANDING_SCHEMA}.streaming"
RAW_STREAMING_PATH = f"/Volumes/{CATALOG_NAME}/{LANDING_SCHEMA}/streaming"

RAW_CUSTOMERS_PATH = "/Volumes/apparel_store/00_landing/streaming/customers"
RAW_SALES_PATH = "/Volumes/apparel_store/00_landing/streaming/sales"
RAW_PRODUCTS_PATH = "/Volumes/apparel_store/00_landing/streaming/items"
RAW_STORES_PATH = "/Volumes/apparel_store/00_landing/streaming/stores"