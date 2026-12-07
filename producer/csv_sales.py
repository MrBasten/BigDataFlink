import csv
from datetime import datetime
from pathlib import Path


INTEGER_FIELDS = (
    "id", "customer_age", "product_quantity", "sale_customer_id", "sale_seller_id",
    "sale_product_id", "sale_quantity", "product_reviews",
)
DECIMAL_FIELDS = ("product_price", "sale_total_price", "product_weight", "product_rating")
DATE_FIELDS = ("sale_date", "product_release_date", "product_expiry_date")
NULLABLE_FIELDS = ("customer_postal_code", "seller_postal_code", "store_state")


def read_batch(directory, number):
    name = "MOCK_DATA.csv" if number == 0 else f"MOCK_DATA ({number}).csv"
    with (Path(directory) / name).open(encoding="utf-8-sig", newline="") as source:
        rows = list(csv.DictReader(source))
    if len(rows) != 1000 or {int(row["id"]) for row in rows} != set(range(1, 1001)):
        raise ValueError(f"{name}: expected 1000 rows with IDs 1 to 1000")
    for row in rows:
        row["source_file"] = number
        for field in INTEGER_FIELDS:
            row[field] = int(row[field])
        for field in DECIMAL_FIELDS:
            row[field] = float(row[field])
        for field in DATE_FIELDS:
            row[field] = datetime.strptime(row[field], "%m/%d/%Y").date().isoformat()
        for field in NULLABLE_FIELDS:
            row[field] = row[field] or None
    return rows
