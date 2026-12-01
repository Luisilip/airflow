from __future__ import annotations

from datetime import datetime, timedelta

import pandas as pd
from airflow.decorators import dag, task
from sqlalchemy import text

from common import (
    get_mssql_engine, get_postgres_engine, row_hash, sanitize_row,
    get_watermark, set_watermark, load_current_dimension, clean_value,
    DIMENSIONS_READY,
)

default_args = {"owner": "airflow", "retries": 1, "retry_delay": timedelta(minutes=2)}


@dag(
    dag_id="dw_adventureworks_dimensions",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["adventureworks", "etl", "individual"],
)
def dw_adventureworks_dimensions():

    @task
    def load_dim_product(run_id: str = None):
        src_engine, dw_engine = get_mssql_engine(), get_postgres_engine()
        wm = get_watermark(dw_engine, "Production.Product")
        with src_engine.connect() as conn:
            df = pd.read_sql(
                text("""
                    SELECT p.ProductID AS product_id, p.Name AS product_name,
                           p.ProductNumber AS product_number, p.Color AS color, p.Size AS size,
                           p.Weight AS weight, p.ListPrice AS list_price, p.StandardCost AS standard_cost,
                           CASE WHEN p.DiscontinuedDate IS NOT NULL THEN CAST(1 AS BIT) ELSE CAST(0 AS BIT) END AS is_discontinued,
                           sc.Name AS subcategory_name, c.Name AS category_name, pm.Name AS model_name,
                           p.ModifiedDate AS modified_date
                    FROM Production.Product p
                    LEFT JOIN Production.ProductSubcategory sc ON sc.ProductSubcategoryID = p.ProductSubcategoryID
                    LEFT JOIN Production.ProductCategory c ON c.ProductCategoryID = sc.ProductCategoryID
                    LEFT JOIN Production.ProductModel pm ON pm.ProductModelID = p.ProductModelID
                    WHERE p.ModifiedDate > :wm
                """),
                conn, params={"wm": wm},
            )
        hash_cols = ["product_name", "product_number", "color", "size", "weight", "list_price",
                     "standard_cost", "subcategory_name", "category_name", "model_name", "is_discontinued"]
        upserts = 0
        if not df.empty:
            df["row_hash"] = df.apply(lambda r: row_hash(r, hash_cols), axis=1)
            with dw_engine.begin() as conn:
                for _, r in df.iterrows():
                    current = conn.execute(
                        text("SELECT product_key, row_hash FROM dw.dim_product WHERE product_id = :bk AND is_current = TRUE"),
                        {"bk": int(r.product_id)},
                    ).fetchone()
                    if current is None or current.row_hash != r.row_hash:
                        if current is not None:
                            conn.execute(text("UPDATE dw.dim_product SET is_current = FALSE, end_date = CURRENT_DATE WHERE product_key = :pk"), {"pk": current.product_key})
                        conn.execute(text("""
                            INSERT INTO dw.dim_product (product_id, product_name, product_number, color, size, weight,
                                list_price, standard_cost, subcategory_name, category_name, model_name, is_discontinued,
                                row_hash, effective_date, is_current)
                            VALUES (:product_id, :product_name, :product_number, :color, :size, :weight, :list_price,
                                :standard_cost, :subcategory_name, :category_name, :model_name, :is_discontinued,
                                :row_hash, CURRENT_DATE, TRUE)
                        """), sanitize_row(r))
                        upserts += 1
        new_wm = df.modified_date.max() if not df.empty else wm
        set_watermark(dw_engine, "Production.Product", new_wm, run_id, "SUCCESS")
        return upserts

    @task
    def load_dim_customer(run_id: str = None):
        src_engine, dw_engine = get_mssql_engine(), get_postgres_engine()
        wm = get_watermark(dw_engine, "Sales.Customer")
        with src_engine.connect() as conn:
            df = pd.read_sql(
                text("""
                    SELECT c.CustomerID AS customer_id,
                           CASE WHEN c.StoreID IS NOT NULL THEN 'Store' ELSE 'Individual' END AS customer_type,
                           COALESCE(p.FirstName + ' ' + p.LastName, s.Name) AS full_name,
                           ea.EmailAddress AS email, ph.PhoneNumber AS phone, s.Name AS store_name,
                           addr.City AS city, sp.Name AS state_province, cr.Name AS country_region,
                           addr.PostalCode AS postal_code, c.ModifiedDate AS modified_date
                    FROM Sales.Customer c
                    LEFT JOIN Person.Person p ON p.BusinessEntityID = c.PersonID
                    LEFT JOIN Sales.Store s ON s.BusinessEntityID = c.StoreID
                    OUTER APPLY (SELECT TOP (1) EmailAddress FROM Person.EmailAddress WHERE BusinessEntityID = c.PersonID ORDER BY EmailAddressID) ea
                    OUTER APPLY (SELECT TOP (1) PhoneNumber FROM Person.PersonPhone WHERE BusinessEntityID = c.PersonID ORDER BY PhoneNumberTypeID) ph
                    OUTER APPLY (
                        SELECT TOP (1) a.City, a.PostalCode, a.StateProvinceID
                        FROM Person.BusinessEntityAddress bea
                        JOIN Person.Address a ON a.AddressID = bea.AddressID
                        WHERE bea.BusinessEntityID = c.PersonID
                        ORDER BY bea.AddressTypeID, bea.AddressID
                    ) addr
                    LEFT JOIN Person.StateProvince sp ON sp.StateProvinceID = addr.StateProvinceID
                    LEFT JOIN Person.CountryRegion cr ON cr.CountryRegionCode = sp.CountryRegionCode
                    WHERE c.ModifiedDate > :wm
                """),
                conn, params={"wm": wm},
            )
        hash_cols = ["customer_type", "full_name", "email", "phone", "store_name", "city",
                     "state_province", "country_region", "postal_code"]
        upserts = 0
        if not df.empty:
            df["row_hash"] = df.apply(lambda r: row_hash(r, hash_cols), axis=1)
            with dw_engine.begin() as conn:
                for _, r in df.iterrows():
                    current = conn.execute(
                        text("SELECT customer_key, row_hash FROM dw.dim_customer WHERE customer_id = :bk AND is_current = TRUE"),
                        {"bk": int(r.customer_id)},
                    ).fetchone()
                    if current is None or current.row_hash != r.row_hash:
                        if current is not None:
                            conn.execute(text("UPDATE dw.dim_customer SET is_current = FALSE, end_date = CURRENT_DATE WHERE customer_key = :pk"), {"pk": current.customer_key})
                        conn.execute(text("""
                            INSERT INTO dw.dim_customer (customer_id, customer_type, full_name, email, phone,
                                store_name, city, state_province, country_region, postal_code, row_hash,
                                effective_date, is_current)
                            VALUES (:customer_id, :customer_type, :full_name, :email, :phone, :store_name,
                                :city, :state_province, :country_region, :postal_code, :row_hash, CURRENT_DATE, TRUE)
                        """), sanitize_row(r))
                        upserts += 1
        new_wm = df.modified_date.max() if not df.empty else wm
        set_watermark(dw_engine, "Sales.Customer", new_wm, run_id, "SUCCESS")
        return upserts

    @task
    def load_dim_salesperson(run_id: str = None):
        src_engine, dw_engine = get_mssql_engine(), get_postgres_engine()
        wm = get_watermark(dw_engine, "Sales.SalesPerson")
        with src_engine.connect() as conn:
            df = pd.read_sql(
                text("""
                    SELECT sp.BusinessEntityID AS salesperson_id, CONCAT(p.FirstName, ' ', p.LastName) AS full_name,
                           e.JobTitle AS job_title, sp.SalesQuota AS sales_quota, sp.CommissionPct AS commission_pct,
                           sp.ModifiedDate AS modified_date
                    FROM Sales.SalesPerson sp
                    JOIN Person.Person p ON p.BusinessEntityID = sp.BusinessEntityID
                    JOIN HumanResources.Employee e ON e.BusinessEntityID = sp.BusinessEntityID
                    WHERE sp.ModifiedDate > :wm
                """),
                conn, params={"wm": wm},
            )
        hash_cols = ["full_name", "job_title", "sales_quota", "commission_pct"]
        affected = 0
        if not df.empty:
            df["row_hash"] = df.apply(lambda r: row_hash(r, hash_cols), axis=1)
            with dw_engine.begin() as conn:
                for _, r in df.iterrows():
                    current = conn.execute(
                        text("SELECT salesperson_key, row_hash FROM dw.dim_salesperson WHERE salesperson_id = :id AND is_current = TRUE"),
                        {"id": int(r.salesperson_id)},
                    ).fetchone()
                    if current is None or current.row_hash != r.row_hash:
                        if current is not None:
                            conn.execute(text("UPDATE dw.dim_salesperson SET is_current = FALSE, end_date = CURRENT_DATE WHERE salesperson_key = :key"), {"key": current.salesperson_key})
                        conn.execute(text("""
                            INSERT INTO dw.dim_salesperson (salesperson_id, full_name, job_title, sales_quota,
                                commission_pct, row_hash, effective_date, is_current)
                            VALUES (:salesperson_id, :full_name, :job_title, :sales_quota, :commission_pct,
                                :row_hash, CURRENT_DATE, TRUE)
                        """), sanitize_row(r))
                        affected += 1
        new_wm = df.modified_date.max() if not df.empty else wm
        set_watermark(dw_engine, "Sales.SalesPerson", new_wm, run_id, "SUCCESS")
        return affected

    @task
    def load_dim_territory(run_id: str = None):
        src_engine, dw_engine = get_mssql_engine(), get_postgres_engine()
        wm = get_watermark(dw_engine, "Sales.SalesTerritory")
        with src_engine.connect() as conn:
            df = pd.read_sql(text("""
                SELECT TerritoryID AS territory_id, Name AS territory_name, CountryRegionCode AS country_region_code,
                       [Group] AS territory_group, ModifiedDate AS modified_date
                FROM Sales.SalesTerritory WHERE ModifiedDate > :wm
            """), conn, params={"wm": wm})
        affected = load_current_dimension(df, dw_engine, "dw.dim_territory", "territory_id",
                                           ["territory_id", "territory_name", "country_region_code", "territory_group"])
        new_wm = df.modified_date.max() if not df.empty else wm
        set_watermark(dw_engine, "Sales.SalesTerritory", new_wm, run_id, "SUCCESS")
        return affected

    @task
    def load_dim_promotion(run_id: str = None):
        src_engine, dw_engine = get_mssql_engine(), get_postgres_engine()
        wm = get_watermark(dw_engine, "Sales.SpecialOffer")
        with src_engine.connect() as conn:
            df = pd.read_sql(text("""
                SELECT SpecialOfferID AS special_offer_id, Description AS description, DiscountPct AS discount_pct,
                       Type AS offer_type, Category AS category, StartDate AS start_date, EndDate AS end_date,
                       ModifiedDate AS modified_date
                FROM Sales.SpecialOffer WHERE ModifiedDate > :wm
            """), conn, params={"wm": wm})
        affected = load_current_dimension(df, dw_engine, "dw.dim_promotion", "special_offer_id",
                                           ["special_offer_id", "description", "discount_pct", "offer_type", "category", "start_date", "end_date"])
        new_wm = df.modified_date.max() if not df.empty else wm
        set_watermark(dw_engine, "Sales.SpecialOffer", new_wm, run_id, "SUCCESS")
        return affected

    @task
    def load_dim_ship_method(run_id: str = None):
        src_engine, dw_engine = get_mssql_engine(), get_postgres_engine()
        wm = get_watermark(dw_engine, "Purchasing.ShipMethod")
        with src_engine.connect() as conn:
            df = pd.read_sql(text("""
                SELECT ShipMethodID AS ship_method_id, Name AS method_name, ShipBase AS ship_base,
                       ShipRate AS ship_rate, ModifiedDate AS modified_date
                FROM Purchasing.ShipMethod WHERE ModifiedDate > :wm
            """), conn, params={"wm": wm})
        affected = load_current_dimension(df, dw_engine, "dw.dim_ship_method", "ship_method_id",
                                           ["ship_method_id", "method_name", "ship_base", "ship_rate"], has_current=False)
        new_wm = df.modified_date.max() if not df.empty else wm
        set_watermark(dw_engine, "Purchasing.ShipMethod", new_wm, run_id, "SUCCESS")
        return affected

    @task(outlets=[DIMENSIONS_READY])
    def dimensions_ready():
        # task sem trabalho real: só existe para marcar, via Dataset, que as
        # 6 dimensões terminaram. A DAG da fato é agendada nesse Dataset.
        return "ok"

    dims = [
        load_dim_product(), load_dim_customer(), load_dim_salesperson(),
        load_dim_territory(), load_dim_promotion(), load_dim_ship_method(),
    ]
    dims >> dimensions_ready()


dw_adventureworks_dimensions()
