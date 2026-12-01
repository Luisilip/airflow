from __future__ import annotations

from datetime import datetime, timedelta

import pandas as pd
from airflow.decorators import dag, task
from psycopg2.extras import execute_values
from sqlalchemy import text

from common import (
    get_mssql_engine, get_postgres_engine, get_watermark, set_watermark, clean_value,
    DIMENSIONS_READY,
)

default_args = {"owner": "airflow", "retries": 1, "retry_delay": timedelta(minutes=2)}


@dag(
    dag_id="dw_adventureworks_fact",
    schedule=[DIMENSIONS_READY],  # dispara sozinha quando a DAG de dimensões termina
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["adventureworks", "etl", "individual"],
)
def dw_adventureworks_fact():

    @task
    def load_fact_sales(run_id: str = None):
        src_engine, dw_engine = get_mssql_engine(), get_postgres_engine()
        wm = get_watermark(dw_engine, "Sales.SalesOrderHeader_Detail")
        with src_engine.connect() as conn:
            df = pd.read_sql(text("""
                SELECT soh.SalesOrderID AS src_sales_order_id, sod.SalesOrderDetailID AS src_sales_order_detail_id,
                       soh.SalesOrderNumber AS sales_order_number,
                       ROW_NUMBER() OVER (PARTITION BY sod.SalesOrderID ORDER BY sod.SalesOrderDetailID) AS sales_order_line_number,
                       soh.OrderDate AS order_date, soh.DueDate AS due_date, soh.ShipDate AS ship_date,
                       soh.CustomerID AS customer_id, sod.ProductID AS product_id, soh.SalesPersonID AS salesperson_id,
                       soh.TerritoryID AS territory_id, sod.SpecialOfferID AS special_offer_id, soh.ShipMethodID AS ship_method_id,
                       sod.OrderQty AS order_qty, sod.UnitPrice AS unit_price, sod.UnitPriceDiscount AS unit_price_discount,
                       sod.LineTotal AS line_total,
                       COALESCE(soh.TaxAmt * (sod.LineTotal / NULLIF(soh.SubTotal, 0)), 0) AS tax_amt,
                       COALESCE(soh.Freight * (sod.LineTotal / NULLIF(soh.SubTotal, 0)), 0) AS freight,
                       p.StandardCost AS standard_cost,
                       CASE WHEN soh.ModifiedDate >= sod.ModifiedDate THEN soh.ModifiedDate ELSE sod.ModifiedDate END AS modified_date
                FROM Sales.SalesOrderHeader soh
                JOIN Sales.SalesOrderDetail sod ON sod.SalesOrderID = soh.SalesOrderID
                JOIN Production.Product p ON p.ProductID = sod.ProductID
                WHERE soh.ModifiedDate > :wm OR sod.ModifiedDate > :wm
            """), conn, params={"wm": wm})

        if df.empty:
            set_watermark(dw_engine, "Sales.SalesOrderHeader_Detail", wm, run_id, "SUCCESS")
            return 0

        df["date_order_key"] = pd.to_datetime(df.order_date).dt.strftime("%Y%m%d").astype(int)
        df["date_due_key"] = pd.to_datetime(df.due_date).dt.strftime("%Y%m%d").astype(int)
        df["date_ship_key"] = pd.to_datetime(df.ship_date).dt.strftime("%Y%m%d").astype("Int64")
        df["total_product_cost"] = df.standard_cost * df.order_qty
        df["gross_profit"] = df.line_total - df.total_product_cost

        dim_lookup = {
            "dw.dim_customer": ("customer_id", "customer_key", True),
            "dw.dim_product": ("product_id", "product_key", True),
            "dw.dim_salesperson": ("salesperson_id", "salesperson_key", True),
            "dw.dim_territory": ("territory_id", "territory_key", True),
            "dw.dim_promotion": ("special_offer_id", "promotion_key", True),
            "dw.dim_ship_method": ("ship_method_id", "ship_method_key", False),
        }
        maps = {}
        with dw_engine.connect() as conn:
            for table, (bk, sk, has_current) in dim_lookup.items():
                flt = " WHERE is_current = TRUE" if has_current else ""
                rows = conn.execute(text(f"SELECT {bk}, {sk} FROM {table}{flt}")).fetchall()
                maps[table] = {r[0]: r[1] for r in rows}

        df["customer_key"] = df["customer_id"].astype("Int64").map(maps["dw.dim_customer"]).astype("Int64")
        df["product_key"] = df["product_id"].astype("Int64").map(maps["dw.dim_product"]).astype("Int64")
        df["salesperson_key"] = df["salesperson_id"].astype("Int64").map(maps["dw.dim_salesperson"]).astype("Int64")
        df["territory_key"] = df["territory_id"].astype("Int64").map(maps["dw.dim_territory"]).astype("Int64")
        df["promotion_key"] = df["special_offer_id"].astype("Int64").map(maps["dw.dim_promotion"]).astype("Int64")
        df["ship_method_key"] = df["ship_method_id"].astype("Int64").map(maps["dw.dim_ship_method"]).astype("Int64")

        missing = df["customer_key"].isna() | df["product_key"].isna()
        df = df.loc[~missing]
        if df.empty:
            return 0

        columns = [
            "date_order_key", "date_due_key", "date_ship_key", "customer_key", "product_key",
            "salesperson_key", "territory_key", "promotion_key", "ship_method_key",
            "sales_order_number", "sales_order_line_number", "order_qty", "unit_price",
            "unit_price_discount", "line_total", "tax_amt", "freight", "standard_cost",
            "total_product_cost", "gross_profit", "src_sales_order_id", "src_sales_order_detail_id",
            "src_modified_date",
        ]
        df = df.rename(columns={"modified_date": "src_modified_date"})
        records = [
            tuple(clean_value(v) for v in row) + (run_id,)
            for row in df[columns].itertuples(index=False)
        ]

        upsert_sql = f"""
            INSERT INTO dw.fact_sales ({", ".join(columns)}, dw_batch_id)
            VALUES %s
            ON CONFLICT (src_sales_order_id, src_sales_order_detail_id) DO UPDATE SET
                date_order_key = EXCLUDED.date_order_key, date_due_key = EXCLUDED.date_due_key,
                date_ship_key = EXCLUDED.date_ship_key, customer_key = EXCLUDED.customer_key,
                product_key = EXCLUDED.product_key, salesperson_key = EXCLUDED.salesperson_key,
                territory_key = EXCLUDED.territory_key, promotion_key = EXCLUDED.promotion_key,
                ship_method_key = EXCLUDED.ship_method_key, order_qty = EXCLUDED.order_qty,
                unit_price = EXCLUDED.unit_price, unit_price_discount = EXCLUDED.unit_price_discount,
                line_total = EXCLUDED.line_total, tax_amt = EXCLUDED.tax_amt, freight = EXCLUDED.freight,
                standard_cost = EXCLUDED.standard_cost, total_product_cost = EXCLUDED.total_product_cost,
                gross_profit = EXCLUDED.gross_profit, src_modified_date = EXCLUDED.src_modified_date,
                dw_batch_id = EXCLUDED.dw_batch_id, dw_load_date = now()
        """
        raw_conn = dw_engine.raw_connection()
        try:
            with raw_conn.cursor() as cur:
                execute_values(cur, upsert_sql, records, page_size=2000)
            raw_conn.commit()
        except Exception:
            raw_conn.rollback()
            raise
        finally:
            raw_conn.close()

        new_wm = df.src_modified_date.max()
        set_watermark(dw_engine, "Sales.SalesOrderHeader_Detail", new_wm, run_id, "SUCCESS")
        return len(records)

    load_fact_sales()


dw_adventureworks_fact()
