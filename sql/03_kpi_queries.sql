-- =====================================================================
-- CONSULTAS DOS 10 INDICADORES (KPIs) - Trabalho Individual
-- Mesmos 10 indicadores do Produto 1 (o domínio analisado é o mesmo:
-- vendas do AdventureWorks), agora calculados sobre o DW alimentado
-- pelas DAGs do Airflow.
-- =====================================================================

-- KPI 01 - Receita Total de Vendas
SELECT ROUND(SUM(f.line_total), 2) AS receita_total
FROM dw.fact_sales f;

-- KPI 02 - Ticket Médio por Pedido
SELECT ROUND(SUM(f.line_total) / COUNT(DISTINCT f.sales_order_number), 2) AS ticket_medio_pedido
FROM dw.fact_sales f;

-- KPI 03 - Margem de Lucro Bruta (%)
SELECT ROUND(SUM(f.gross_profit) / NULLIF(SUM(f.line_total), 0) * 100, 2) AS margem_bruta_pct
FROM dw.fact_sales f;

-- KPI 04 - Quantidade Total de Itens Vendidos
SELECT SUM(f.order_qty) AS quantidade_total_itens
FROM dw.fact_sales f;

-- KPI 05 - Receita por Categoria de Produto
SELECT
    p.category_name,
    ROUND(SUM(f.line_total), 2) AS receita,
    ROUND(100.0 * SUM(f.line_total) / SUM(SUM(f.line_total)) OVER (), 2) AS pct_receita
FROM dw.fact_sales f
JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.category_name
ORDER BY receita DESC;

-- KPI 06 - Receita por Território de Vendas
SELECT
    t.territory_name,
    t.territory_group,
    ROUND(SUM(f.line_total), 2) AS receita
FROM dw.fact_sales f
JOIN dw.dim_territory t ON t.territory_key = f.territory_key
GROUP BY t.territory_name, t.territory_group
ORDER BY receita DESC;

-- KPI 07 - Percentual Médio de Desconto Aplicado
SELECT ROUND(AVG(f.unit_price_discount) * 100, 2) AS desconto_medio_pct
FROM dw.fact_sales f
WHERE f.unit_price_discount > 0;

-- KPI 08 - Receita por Vendedor
SELECT
    sp.full_name AS vendedor,
    ROUND(SUM(f.line_total), 2) AS receita_gerada,
    sp.sales_quota,
    ROUND(SUM(f.line_total) / NULLIF(sp.sales_quota, 0) * 100, 2) AS pct_atingimento_meta
FROM dw.fact_sales f
JOIN dw.dim_salesperson sp ON sp.salesperson_key = f.salesperson_key
GROUP BY sp.full_name, sp.sales_quota
ORDER BY receita_gerada DESC;

-- KPI 09 - Crescimento de Vendas Mês a Mês (MoM %)
WITH receita_mensal AS (
    SELECT d.year_number, d.month_number, SUM(f.line_total) AS receita
    FROM dw.fact_sales f
    JOIN dw.dim_date d ON d.date_key = f.date_order_key
    GROUP BY d.year_number, d.month_number
)
SELECT
    year_number, month_number, receita,
    LAG(receita) OVER (ORDER BY year_number, month_number) AS receita_mes_anterior,
    ROUND(
        (receita - LAG(receita) OVER (ORDER BY year_number, month_number))
        / NULLIF(LAG(receita) OVER (ORDER BY year_number, month_number), 0) * 100
    , 2) AS crescimento_mom_pct
FROM receita_mensal
ORDER BY year_number, month_number;

-- KPI 10 - Prazo Médio de Entrega (Lead Time)
SELECT ROUND(AVG(ship.full_date - ord.full_date), 2) AS lead_time_medio_dias
FROM dw.fact_sales f
JOIN dw.dim_date ord  ON ord.date_key = f.date_order_key
JOIN dw.dim_date ship ON ship.date_key = f.date_ship_key
WHERE f.date_ship_key IS NOT NULL;
