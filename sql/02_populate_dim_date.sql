INSERT INTO dw.dim_date (
    date_key, full_date, day_of_month, day_name, day_of_week, is_weekend,
    week_of_year, month_number, month_name, quarter_number, year_number,
    fiscal_year, fiscal_quarter
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INT,
    d::DATE,
    EXTRACT(DAY FROM d)::SMALLINT,
    TO_CHAR(d, 'TMDay'),
    EXTRACT(DOW FROM d)::SMALLINT + 1,
    (EXTRACT(DOW FROM d) IN (0,6)),
    EXTRACT(WEEK FROM d)::SMALLINT,
    EXTRACT(MONTH FROM d)::SMALLINT,
    TO_CHAR(d, 'TMMonth'),
    EXTRACT(QUARTER FROM d)::SMALLINT,
    EXTRACT(YEAR FROM d)::SMALLINT,
    (EXTRACT(YEAR FROM d) + CASE WHEN EXTRACT(MONTH FROM d) >= 7 THEN 1 ELSE 0 END)::SMALLINT,
    (((EXTRACT(MONTH FROM d)::INT + 5) % 12) / 3 + 1)::SMALLINT
FROM GENERATE_SERIES('2005-01-01'::DATE, '2016-12-31'::DATE, INTERVAL '1 day') AS d
ON CONFLICT (date_key) DO NOTHING;
