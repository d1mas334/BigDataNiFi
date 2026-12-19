-- Метрики источника. Несогласованность цены и суммы является свойством набора.
CREATE OR REPLACE VIEW report.quality AS
SELECT count(*) AS records, count(DISTINCT source_file) AS files,
       count(DISTINCT (source_file, id)) AS unique_keys,
       min(sold_on) AS first_sale, max(sold_on) AS last_sale,
       sum(units) AS units, sum(revenue) AS revenue,
       count(*) FILTER (WHERE units <= 0 OR revenue < 0 OR price < 0
                        OR rating NOT BETWEEN 0 AND 5 OR reviews < 0) AS invalid_values,
       count(*) FILTER (WHERE price * units <> revenue) AS amount_mismatches,
       count(DISTINCT customer) AS clients, count(DISTINCT product) AS products
FROM report.sales;
