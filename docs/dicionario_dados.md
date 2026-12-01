# Dicionário de Dados — Data Warehouse AdventureWorks (schema `dw`)

## FACT_SALES (grão: 1 linha por item de pedido de venda)

| Coluna | Tipo | Descrição |
|---|---|---|
| sales_fact_id | BIGSERIAL (PK) | Chave substituta da fato |
| date_order_key / date_due_key / date_ship_key | INT (FK dim_date) | Datas de pedido, vencimento e envio (role-playing) |
| customer_key | BIGINT (FK dim_customer) | Cliente da compra |
| product_key | BIGINT (FK dim_product) | Produto vendido |
| salesperson_key | BIGINT (FK dim_salesperson) | Vendedor responsável |
| territory_key | BIGINT (FK dim_territory) | Território de vendas |
| promotion_key | BIGINT (FK dim_promotion) | Oferta especial aplicada, se houver |
| ship_method_key | BIGINT (FK dim_ship_method) | Método de envio |
| sales_order_number / sales_order_line_number | — | Dimensão degenerada: número e linha do pedido |
| order_qty, unit_price, unit_price_discount, line_total, tax_amt, freight | NUMERIC | Medidas de venda |
| standard_cost, total_product_cost, gross_profit | NUMERIC | Medidas de custo e lucro |
| src_sales_order_id, src_sales_order_detail_id | INT | Chave natural de origem (controle de idempotência) |
| src_modified_date | TIMESTAMP | Data de modificação na origem (controle incremental) |
| dw_batch_id | VARCHAR | **run_id da execução da DAG do Airflow** que gravou/atualizou a linha |
| dw_load_date | TIMESTAMP | Data/hora da carga no DW |

## Dimensões (síntese — ver DDL para a lista completa de colunas)

| Dimensão | Chave natural | Estratégia |
|---|---|---|
| DIM_DATE | date_key (YYYYMMDD) | Carga única (calendário pré-gerado) |
| DIM_CUSTOMER | CustomerID | SCD Tipo 2 |
| DIM_PRODUCT | ProductID | SCD Tipo 2 |
| DIM_SALESPERSON | BusinessEntityID (vendedor) | SCD Tipo 2 |
| DIM_TERRITORY | TerritoryID | Upsert simples |
| DIM_PROMOTION | SpecialOfferID | Upsert simples |
| DIM_SHIP_METHOD | ShipMethodID | Upsert simples |

## Controle do ETL

| Tabela | Finalidade |
|---|---|
| dw.etl_control | Watermark por tabela de origem + `last_dag_run_id` (run_id da última execução da DAG que atualizou aquela tabela) |
