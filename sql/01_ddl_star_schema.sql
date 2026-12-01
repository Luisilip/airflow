-- =====================================================================
-- TRABALHO INDIVIDUAL - Data Warehouse AdventureWorks com Apache Airflow
-- Banco próprio (separado do trabalho em grupo), mesma modelagem estrela
-- do Produto 1: 1 fato (grão = item do pedido de venda) + 7 dimensões.
-- =====================================================================

-- Rode antes, no psql, para criar o banco (se ainda não existir):
--   psql -U postgres -h localhost -c "CREATE DATABASE dw_adventureworks_airflow"

CREATE SCHEMA IF NOT EXISTS dw;

-- ---------------------------------------------------------------------
-- DIMENSÃO DATA (role-playing: pedido, vencimento, envio)
-- ---------------------------------------------------------------------
CREATE TABLE dw.dim_date (
    date_key            INT PRIMARY KEY,
    full_date            DATE NOT NULL,
    day_of_month          SMALLINT NOT NULL,
    day_name             VARCHAR(15) NOT NULL,
    day_of_week           SMALLINT NOT NULL,
    is_weekend            BOOLEAN NOT NULL,
    week_of_year          SMALLINT NOT NULL,
    month_number          SMALLINT NOT NULL,
    month_name            VARCHAR(15) NOT NULL,
    quarter_number         SMALLINT NOT NULL,
    year_number            SMALLINT NOT NULL,
    fiscal_year           SMALLINT NOT NULL,
    fiscal_quarter         SMALLINT NOT NULL
);

-- ---------------------------------------------------------------------
-- DIMENSÃO CLIENTE (SCD Tipo 2)
-- ---------------------------------------------------------------------
CREATE TABLE dw.dim_customer (
    customer_key          BIGSERIAL PRIMARY KEY,
    customer_id           INT NOT NULL,
    customer_type          VARCHAR(20) NOT NULL,
    full_name             VARCHAR(150),
    email                VARCHAR(100),
    phone                VARCHAR(30),
    store_name             VARCHAR(150),
    city                 VARCHAR(60),
    state_province         VARCHAR(60),
    country_region         VARCHAR(60),
    postal_code            VARCHAR(20),
    row_hash              VARCHAR(64) NOT NULL,
    effective_date         DATE NOT NULL,
    end_date              DATE,
    is_current            BOOLEAN NOT NULL DEFAULT TRUE,
    dw_created_at          TIMESTAMP NOT NULL DEFAULT now(),
    dw_updated_at          TIMESTAMP NOT NULL DEFAULT now()
);
CREATE INDEX ix_dim_customer_bk ON dw.dim_customer (customer_id, is_current);

-- ---------------------------------------------------------------------
-- DIMENSÃO PRODUTO (SCD Tipo 2)
-- ---------------------------------------------------------------------
CREATE TABLE dw.dim_product (
    product_key            BIGSERIAL PRIMARY KEY,
    product_id             INT NOT NULL,
    product_name           VARCHAR(150) NOT NULL,
    product_number          VARCHAR(30),
    color                 VARCHAR(30),
    size                 VARCHAR(10),
    weight                NUMERIC(10,2),
    list_price             NUMERIC(12,2),
    standard_cost           NUMERIC(12,4),
    subcategory_name         VARCHAR(80),
    category_name           VARCHAR(80),
    model_name             VARCHAR(120),
    is_discontinued          BOOLEAN NOT NULL DEFAULT FALSE,
    row_hash               VARCHAR(64) NOT NULL,
    effective_date          DATE NOT NULL,
    end_date               DATE,
    is_current             BOOLEAN NOT NULL DEFAULT TRUE,
    dw_created_at           TIMESTAMP NOT NULL DEFAULT now(),
    dw_updated_at           TIMESTAMP NOT NULL DEFAULT now()
);
CREATE INDEX ix_dim_product_bk ON dw.dim_product (product_id, is_current);

-- ---------------------------------------------------------------------
-- DIMENSÃO VENDEDOR (SCD Tipo 2)
-- ---------------------------------------------------------------------
CREATE TABLE dw.dim_salesperson (
    salesperson_key         BIGSERIAL PRIMARY KEY,
    salesperson_id          INT NOT NULL,
    full_name              VARCHAR(150),
    job_title              VARCHAR(80),
    sales_quota             NUMERIC(14,2),
    commission_pct           NUMERIC(6,4),
    row_hash               VARCHAR(64) NOT NULL,
    effective_date          DATE NOT NULL,
    end_date               DATE,
    is_current             BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE INDEX ix_dim_salesperson_bk ON dw.dim_salesperson (salesperson_id, is_current);

-- ---------------------------------------------------------------------
-- DIMENSÃO TERRITÓRIO DE VENDAS
-- ---------------------------------------------------------------------
CREATE TABLE dw.dim_territory (
    territory_key           BIGSERIAL PRIMARY KEY,
    territory_id            INT NOT NULL,
    territory_name           VARCHAR(80) NOT NULL,
    country_region_code       VARCHAR(10),
    territory_group           VARCHAR(50),
    is_current              BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE INDEX ix_dim_territory_bk ON dw.dim_territory (territory_id);

-- ---------------------------------------------------------------------
-- DIMENSÃO PROMOÇÃO / OFERTA ESPECIAL
-- ---------------------------------------------------------------------
CREATE TABLE dw.dim_promotion (
    promotion_key           BIGSERIAL PRIMARY KEY,
    special_offer_id         INT NOT NULL,
    description             VARCHAR(255),
    discount_pct             NUMERIC(6,4),
    offer_type              VARCHAR(80),
    category                VARCHAR(80),
    start_date              DATE,
    end_date                DATE,
    is_current              BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE INDEX ix_dim_promotion_bk ON dw.dim_promotion (special_offer_id);

-- ---------------------------------------------------------------------
-- DIMENSÃO MÉTODO DE ENVIO
-- ---------------------------------------------------------------------
CREATE TABLE dw.dim_ship_method (
    ship_method_key          BIGSERIAL PRIMARY KEY,
    ship_method_id           INT NOT NULL,
    method_name             VARCHAR(80) NOT NULL,
    ship_base               NUMERIC(10,2),
    ship_rate               NUMERIC(10,2)
);
CREATE INDEX ix_dim_ship_method_bk ON dw.dim_ship_method (ship_method_id);

-- ---------------------------------------------------------------------
-- TABELA FATO: VENDAS (grão = item do pedido de venda)
-- ---------------------------------------------------------------------
CREATE TABLE dw.fact_sales (
    sales_fact_id           BIGSERIAL PRIMARY KEY,
    date_order_key           INT NOT NULL REFERENCES dw.dim_date (date_key),
    date_due_key            INT NOT NULL REFERENCES dw.dim_date (date_key),
    date_ship_key            INT REFERENCES dw.dim_date (date_key),
    customer_key            BIGINT NOT NULL REFERENCES dw.dim_customer (customer_key),
    product_key             BIGINT NOT NULL REFERENCES dw.dim_product (product_key),
    salesperson_key           BIGINT REFERENCES dw.dim_salesperson (salesperson_key),
    territory_key            BIGINT REFERENCES dw.dim_territory (territory_key),
    promotion_key            BIGINT REFERENCES dw.dim_promotion (promotion_key),
    ship_method_key           BIGINT REFERENCES dw.dim_ship_method (ship_method_key),
    sales_order_number         VARCHAR(30) NOT NULL,
    sales_order_line_number      SMALLINT NOT NULL,
    order_qty               INT NOT NULL,
    unit_price              NUMERIC(12,4) NOT NULL,
    unit_price_discount        NUMERIC(6,4) NOT NULL DEFAULT 0,
    line_total              NUMERIC(14,4) NOT NULL,
    tax_amt                 NUMERIC(12,4) NOT NULL DEFAULT 0,
    freight                 NUMERIC(12,4) NOT NULL DEFAULT 0,
    standard_cost             NUMERIC(12,4) NOT NULL,
    total_product_cost         NUMERIC(14,4) NOT NULL,
    gross_profit             NUMERIC(14,4) NOT NULL,
    src_sales_order_id         INT NOT NULL,
    src_sales_order_detail_id     INT NOT NULL,
    src_modified_date          TIMESTAMP NOT NULL,
    dw_batch_id              VARCHAR(255) NOT NULL,  -- run_id da DAG do Airflow; precisa ser largo porque
                                                      -- run_ids disparados por Dataset ficam maiores que os
                                                      -- manuais (ex.: "dataset_triggered__2026-12-01T01:21:50...")
    dw_load_date             TIMESTAMP NOT NULL DEFAULT now(),
    CONSTRAINT uq_fact_sales_src UNIQUE (src_sales_order_id, src_sales_order_detail_id)
);
CREATE INDEX ix_fact_sales_date_order ON dw.fact_sales (date_order_key);
CREATE INDEX ix_fact_sales_customer  ON dw.fact_sales (customer_key);
CREATE INDEX ix_fact_sales_product   ON dw.fact_sales (product_key);
CREATE INDEX ix_fact_sales_territory  ON dw.fact_sales (territory_key);
CREATE INDEX ix_fact_sales_salesperson ON dw.fact_sales (salesperson_key);

-- ---------------------------------------------------------------------
-- ÍNDICES ÚNICOS exigidos pelos UPSERTs das dimensões "sem histórico"
-- (mesma pegadinha do Produto 1 - sem isso, o ON CONFLICT falha)
-- ---------------------------------------------------------------------
CREATE UNIQUE INDEX ux_dim_territory_current
    ON dw.dim_territory (territory_id) WHERE is_current = TRUE;
CREATE UNIQUE INDEX ux_dim_promotion_current
    ON dw.dim_promotion (special_offer_id) WHERE is_current = TRUE;
CREATE UNIQUE INDEX ux_dim_ship_method_id
    ON dw.dim_ship_method (ship_method_id);

-- ---------------------------------------------------------------------
-- TABELA DE CONTROLE DO ETL INCREMENTAL (watermark)
-- O Airflow também tem seu próprio controle de execuções, mas o
-- watermark por tabela de origem continua sendo nosso, no DW -
-- é ele que decide o "WHERE ModifiedDate > :wm" de cada extração.
-- ---------------------------------------------------------------------
CREATE TABLE dw.etl_control (
    source_table            VARCHAR(100) PRIMARY KEY,
    last_watermark            TIMESTAMP NOT NULL,
    last_dag_run_id            VARCHAR(100),
    last_run_status            VARCHAR(20),
    last_run_at              TIMESTAMP
);

INSERT INTO dw.etl_control (source_table, last_watermark)
VALUES
    ('Production.Product', '1900-01-01'),
    ('Sales.Customer', '1900-01-01'),
    ('Sales.SalesPerson', '1900-01-01'),
    ('Sales.SalesTerritory', '1900-01-01'),
    ('Sales.SpecialOffer', '1900-01-01'),
    ('Purchasing.ShipMethod', '1900-01-01'),
    ('Sales.SalesOrderHeader_Detail', '1900-01-01');
