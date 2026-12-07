DO $$
BEGIN
    IF (SELECT (count(*), sum(quantity), sum(total_price))
        FROM mart.fact_sale) IS DISTINCT FROM ROW(10000::bigint, 54623::bigint, 2529852.12::numeric)
        OR (SELECT count(DISTINCT source_file) FROM mart.fact_sale) <> 10
        OR EXISTS (SELECT 1 FROM mart.fact_sale GROUP BY source_file HAVING count(*) <> 1000)
        OR (SELECT count(*) FROM mart.dim_date) <> 364
        OR EXISTS (
            SELECT 1 FROM mart.dim_date
            WHERE sale_year <> extract(year FROM sale_date)
               OR sale_month <> extract(month FROM sale_date)
               OR sale_quarter <> extract(quarter FROM sale_date)
        )
    THEN
        RAISE EXCEPTION 'Flink star is incomplete or has unexpected sale totals';
    END IF;
END;
$$;

SELECT source_file, count(*) AS sales, sum(quantity) AS units_sold, sum(total_price) AS revenue
FROM mart.fact_sale
GROUP BY source_file
ORDER BY source_file;

SELECT count(*) AS sales, sum(quantity) AS units_sold, sum(total_price) AS revenue
FROM mart.fact_sale;
