"""Moduł ciągłości danych dla Lab 8 (Delta Lakehouse - część 2).

Sprawdza, czy na dysku w ``../lakehouse_data/silver`` znajdują się już tabele Delta
utworzone podczas Lab 7 (wraz z przyrostową paczką zamówień ``day2``).
- Jeśli TAK: pomija przebudowę i jedynie rejestruje schemat ``ecommerce_silver``
  oraz tabele zewnętrzne w bieżącej sesji ``SparkSession`` (< 0.5 s).
- Jeśli NIE (np. świeży kontener / nowy Codespace): automatycznie wywołuje generator
  ``ecommerce_data_gen.py`` z ``lab_07`` i odtwarza warstwy Bronze -> Silver (~5 s).
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pyspark.sql.types import DecimalType, DoubleType

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


REPO_ROOT = Path(__file__).resolve().parent.parent
LAB07_DIR = REPO_ROOT / "lab_07"
if str(LAB07_DIR) not in sys.path:
    sys.path.insert(0, str(LAB07_DIR))

from ecommerce_data_gen import generate_ecommerce_dataset  # noqa: E402


def _ingest_to_bronze(
    df: DataFrame,
    bronze_dir: Path,
    table_name: str,
    source_name: str,
    mode: str = "overwrite",
    merge_schema: bool = False,
) -> Path:
    target = (bronze_dir / table_name).resolve()
    writer = (
        df.withColumn("_ingestion_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit(source_name))
        .write.format("delta")
        .mode(mode)
    )
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    writer.save(str(target))
    return target


def _silver_tables_valid(spark: SparkSession, silver_dir: Path) -> bool:
    required = ("customers", "products", "orders")
    for name in required:
        if not (silver_dir / name / "_delta_log").exists():
            return False
    orders_cols = set(spark.read.format("delta").load(str(silver_dir / "orders")).columns)
    return "promo_code" in orders_cols and "line_total" in orders_cols


def ensure_silver_ready(
    spark: SparkSession,
    lakehouse_root: str | Path | None = None,
    raw_dir: str | Path | None = None,
    force_rebuild: bool = False,
) -> dict[str, Path]:
    """Gwarantuje obecność tabel Silver z Lab 7 na dysku oraz w katalogu Spark SQL."""
    lh_root = Path(lakehouse_root).resolve() if lakehouse_root else (REPO_ROOT / "lakehouse_data").resolve()
    raw_path = Path(raw_dir).resolve() if raw_dir else (LAB07_DIR / "data" / "raw").resolve()

    bronze_dir = lh_root / "bronze"
    silver_dir = lh_root / "silver"
    gold_dir = lh_root / "gold"
    lh_root.mkdir(parents=True, exist_ok=True)
    gold_dir.mkdir(parents=True, exist_ok=True)

    raw_paths = generate_ecommerce_dataset(base_dir=raw_path, force=False)

    if not force_rebuild and _silver_tables_valid(spark, silver_dir):
        print(f"Wykryto gotową warstwę Silver z Lab 7 w: {silver_dir}")
    else:
        print("Brak kompletnej warstwy Silver z Lab 7 - odtwarzam potok Bronze -> Silver...")
        shutil.rmtree(bronze_dir, ignore_errors=True)
        shutil.rmtree(silver_dir, ignore_errors=True)

        # 1. Warstwa Bronze (day1 + day2 dla zamówień)
        df_cust_raw = spark.read.csv(str(raw_paths["customers_day1"]), header=True, inferSchema=True)
        df_prod_raw = spark.read.json(str(raw_paths["products_day1"]))
        df_ord_raw = spark.read.csv(str(raw_paths["orders_day1"]), header=True, inferSchema=True)
        df_ord_d2_raw = spark.read.csv(str(raw_paths["orders_day2_incremental"]), header=True, inferSchema=True)

        bronze_cust = _ingest_to_bronze(df_cust_raw, bronze_dir, "customers", "customers_day1.csv")
        bronze_prod = _ingest_to_bronze(df_prod_raw, bronze_dir, "products", "products_day1.json")
        bronze_ord = _ingest_to_bronze(df_ord_raw, bronze_dir, "orders", "orders_day1.csv")
        _ingest_to_bronze(
            df_ord_d2_raw,
            bronze_dir,
            "orders",
            "orders_day2_incremental.csv",
            mode="append",
            merge_schema=True,
        )

        # 2. Warstwa Silver (day1)
        df_cust_silver = (
            spark.read.format("delta")
            .load(str(bronze_cust))
            .withColumn("city", F.initcap(F.trim(F.col("city"))))
            .withColumn(
                "email",
                F.when(F.trim(F.col("email")) == "", F.lit(None)).otherwise(F.trim(F.col("email"))),
            )
            .withColumn("signup_date", F.to_date("signup_date"))
            .drop("_ingestion_ts", "_source_file")
            .dropDuplicates(["customer_id"])
        )
        df_cust_silver.write.format("delta").mode("overwrite").save(str(silver_dir / "customers"))

        df_prod_silver = (
            spark.read.format("delta")
            .load(str(bronze_prod))
            .withColumn("unit_price", F.col("unit_price").cast(DecimalType(10, 2)))
            .filter(F.col("unit_price") > 0)
            .drop("_ingestion_ts", "_source_file")
            .dropDuplicates(["product_id"])
        )
        df_prod_silver.write.format("delta").mode("overwrite").save(str(silver_dir / "products"))

        # Odczyt tylko paczki day1 do inicjalnego stanu Silver orders, a następnie MERGE day2
        df_ord_silver_d1 = (
            spark.read.format("delta")
            .load(str(bronze_ord))
            .filter(F.col("_source_file") == "orders_day1.csv")
            .filter(
                (F.col("quantity") > 0)
                & (F.col("unit_price") > 0)
                & F.col("status").isNotNull()
                & (F.trim(F.col("status")) != "")
            )
            .withColumn("order_ts", F.to_timestamp("order_ts"))
            .withColumn("unit_price", F.col("unit_price").cast(DecimalType(10, 2)))
            .withColumn("discount_pct", F.col("discount_pct").cast(DoubleType()))
            .withColumn(
                "line_total",
                F.round(
                    F.col("quantity") * F.col("unit_price") * (1.0 - F.col("discount_pct")),
                    2,
                ).cast(DecimalType(12, 2)),
            )
            .drop("_ingestion_ts", "_source_file", "promo_code")
            .dropDuplicates(["order_item_id"])
        )
        silver_ord_path = str((silver_dir / "orders").resolve())
        df_ord_silver_d1.write.format("delta").mode("overwrite").save(silver_ord_path)

        df_ord_d2_clean = (
            df_ord_d2_raw.filter(
                (F.col("quantity") > 0)
                & (F.col("unit_price") > 0)
                & F.col("status").isNotNull()
                & (F.trim(F.col("status")) != "")
            )
            .withColumn("order_ts", F.to_timestamp("order_ts"))
            .withColumn("unit_price", F.col("unit_price").cast(DecimalType(10, 2)))
            .withColumn("discount_pct", F.col("discount_pct").cast(DoubleType()))
            .withColumn(
                "promo_code",
                F.when(F.trim(F.col("promo_code")) == "", F.lit(None)).otherwise(F.trim(F.col("promo_code"))),
            )
            .withColumn(
                "line_total",
                F.round(
                    F.col("quantity") * F.col("unit_price") * (1.0 - F.col("discount_pct")),
                    2,
                ).cast(DecimalType(12, 2)),
            )
            .dropDuplicates(["order_item_id"])
        )

        prev_auto_merge = spark.conf.get("spark.databricks.delta.schema.autoMerge.enabled", "false")
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
        try:
            dt_silver_orders = DeltaTable.forPath(spark, silver_ord_path)
            (
                dt_silver_orders.alias("t")
                .merge(df_ord_d2_clean.alias("s"), "t.order_item_id = s.order_item_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        finally:
            spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", prev_auto_merge)

        print("Warstwa Silver (day1 + day2) została pomyślnie odtworzona.")

    # 3. Rejestracja tabel w katalogu bieżącej sesji Spark SQL
    spark.sql("CREATE SCHEMA IF NOT EXISTS ecommerce_silver")
    for tbl in ("customers", "products", "orders"):
        uri = (silver_dir / tbl).resolve().as_uri()
        spark.sql(f"CREATE TABLE IF NOT EXISTS ecommerce_silver.{tbl} USING DELTA LOCATION '{uri}'")

    counts = {
        tbl: spark.table(f"ecommerce_silver.{tbl}").count()
        for tbl in ("customers", "products", "orders")
    }
    print(
        "Zarejestrowano schemat ecommerce_silver -> "
        f"customers: {counts['customers']}, products: {counts['products']}, orders: {counts['orders']}"
    )

    return {
        "lakehouse_root": lh_root,
        "bronze_dir": bronze_dir,
        "silver_dir": silver_dir,
        "gold_dir": gold_dir,
        **raw_paths,
    }
