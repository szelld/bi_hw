"""A regressziós teszt "golden" értékeinek előállítása – a pipeline-tól függetlenül,
közvetlenül a Kaggle CSV-kből, pandas-szal. Így a teszt két külön úton számolt eredményt vet össze.

Futtatás:  uv run python tests/make_golden.py     (kimenet: tests/golden/kpi_monthly.csv)
"""
import zipfile
from pathlib import Path

import pandas as pd

from mercado_lens import config

MONTHS = ["2017-05", "2017-08", "2017-11", "2018-01"]
TARGET = Path(__file__).parent / "golden" / "kpi_monthly.csv"


def main() -> None:
    with zipfile.ZipFile(config.KAGGLE_DIR / "brazilian-ecommerce.zip") as archive:
        orders = pd.read_csv(archive.open("olist_orders_dataset.csv"), dtype=str)
        items = pd.read_csv(archive.open("olist_order_items_dataset.csv"), dtype={"order_id": str})
        reviews = pd.read_csv(archive.open("olist_order_reviews_dataset.csv"), dtype={"review_id": str, "order_id": str})

    orders["month"] = orders["order_purchase_timestamp"].str[:7]
    orders["canceled"] = orders["order_status"].isin(["canceled", "unavailable"])
    orders["delivered"] = (orders["order_status"] == "delivered") & orders["order_delivered_customer_date"].notna()
    delivered_day = pd.to_datetime(orders["order_delivered_customer_date"]).dt.normalize()
    estimated_day = pd.to_datetime(orders["order_estimated_delivery_date"]).dt.normalize()
    orders["late"] = orders["delivered"] & (delivered_day > estimated_day)

    items["value"] = items["price"] + items["freight_value"]
    order_value = items.groupby("order_id")["value"].sum().rename("value")
    orders = orders.join(order_value, on="order_id")
    orders["value"] = orders["value"].fillna(0)

    # értékelés: review_id-nként a legutolsó válasz, majd rendelésenként a legfrissebb
    reviews = reviews.sort_values(["review_answer_timestamp", "order_id"], ascending=[False, True])
    reviews = reviews.drop_duplicates("review_id", keep="first")
    reviews = reviews.sort_values(["review_answer_timestamp", "review_id"], ascending=[False, True])
    reviews = reviews.drop_duplicates("order_id", keep="first")
    orders = orders.merge(reviews[["order_id", "review_score"]], on="order_id", how="left")

    rows = []
    for month in MONTHS:
        subset = orders[orders["month"] == month]
        rows.append(
            {
                "month": month,
                "orders": len(subset),
                "revenue_brl": round(float(subset.loc[~subset["canceled"], "value"].sum()), 2),
                "delivered_orders": int(subset["delivered"].sum()),
                "late_orders": int(subset["late"].sum()),
                "avg_review_score": round(float(subset["review_score"].mean()), 4),
            }
        )
    TARGET.parent.mkdir(exist_ok=True)
    pd.DataFrame(rows).to_csv(TARGET, index=False, lineterminator="\n")
    print(pd.DataFrame(rows).to_string(index=False))


if __name__ == "__main__":
    main()
