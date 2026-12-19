-- 1. Товары
CREATE OR REPLACE VIEW report.products AS
SELECT product, sum(units) AS units, sum(revenue) AS revenue,
       round(avg(rating), 3) AS rating, sum(reviews) AS reviews
FROM report.sales GROUP BY product;

CREATE OR REPLACE VIEW report.top_products AS
SELECT product, units FROM report.products ORDER BY units DESC, product LIMIT 10;

CREATE OR REPLACE VIEW report.categories AS
SELECT product_category, sum(revenue) AS revenue
FROM report.sales GROUP BY product_category ORDER BY revenue DESC;

-- 2. Покупатели
CREATE OR REPLACE VIEW report.clients AS
SELECT customer, full_name, sum(revenue) AS revenue, round(avg(revenue), 2) AS avg_check
FROM report.sales GROUP BY customer, full_name;

CREATE OR REPLACE VIEW report.top_clients AS
SELECT full_name, revenue, customer FROM report.clients
ORDER BY revenue DESC, customer LIMIT 10;

CREATE OR REPLACE VIEW report.client_countries AS
SELECT customer_country, count(DISTINCT customer) AS clients
FROM report.sales GROUP BY customer_country ORDER BY clients DESC, customer_country;

-- 3. Динамика продаж
CREATE OR REPLACE VIEW report.months AS
SELECT date_trunc('month', sold_on::timestamp)::date AS month, sum(revenue) AS revenue,
       count(*) AS orders, round(avg(revenue), 2) AS avg_check
FROM report.sales GROUP BY 1 ORDER BY 1;

CREATE OR REPLACE VIEW report.years AS
SELECT extract(year FROM sold_on)::int AS year, sum(revenue) AS revenue, count(*) AS orders
FROM report.sales GROUP BY 1 ORDER BY 1;

CREATE OR REPLACE VIEW report.comparison AS
WITH comparison AS (
  SELECT month, revenue, lag(revenue) OVER (ORDER BY month) AS previous
  FROM report.months
)
SELECT month, revenue, previous, revenue - previous AS difference,
       round(100 * (revenue - previous) / nullif(previous, 0), 2) AS growth_pct
FROM comparison ORDER BY month;

-- 4. Магазины
CREATE OR REPLACE VIEW report.stores AS
SELECT store_name, sum(revenue) AS revenue, round(avg(revenue), 2) AS avg_check
FROM report.sales GROUP BY store_name;

CREATE OR REPLACE VIEW report.top_stores AS
SELECT store_name, revenue FROM report.stores ORDER BY revenue DESC, store_name LIMIT 5;

CREATE OR REPLACE VIEW report.store_locations AS
SELECT store_country, store_city, count(*) AS orders, sum(units) AS units, sum(revenue) AS revenue
FROM report.sales GROUP BY store_country, store_city ORDER BY revenue DESC;

-- 5. Поставщики
CREATE OR REPLACE VIEW report.suppliers AS
SELECT supplier_name, sum(revenue) AS revenue, round(avg(price), 2) AS avg_price
FROM report.sales GROUP BY supplier_name;

CREATE OR REPLACE VIEW report.top_suppliers AS
SELECT supplier_name, revenue FROM report.suppliers ORDER BY revenue DESC, supplier_name LIMIT 5;

CREATE OR REPLACE VIEW report.supplier_countries AS
SELECT supplier_country, count(*) AS orders, sum(units) AS units, sum(revenue) AS revenue
FROM report.sales GROUP BY supplier_country ORDER BY revenue DESC;

-- 6. Качество продукции
CREATE OR REPLACE VIEW report.best AS
SELECT product, rating FROM report.products ORDER BY rating DESC, product LIMIT 10;

CREATE OR REPLACE VIEW report.worst AS
SELECT product, rating FROM report.products ORDER BY rating, product LIMIT 10;

CREATE OR REPLACE VIEW report.correlation AS
SELECT round(corr(mean_rating, volume)::numeric, 5) AS pearson_r
FROM (SELECT product, avg(rating) AS mean_rating, sum(units) AS volume
      FROM report.sales GROUP BY product) AS per_product;

CREATE OR REPLACE VIEW report.most_reviewed AS
SELECT product, reviews FROM report.products ORDER BY reviews DESC, product LIMIT 10;
