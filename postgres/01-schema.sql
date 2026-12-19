CREATE DATABASE metabase;

-- Сохраняем исходные значения, в том числе ведущие нули индексов.
CREATE TABLE sales_raw (
    source_file text NOT NULL,
    id text NOT NULL,
    customer_first_name text NOT NULL,
    customer_last_name text NOT NULL,
    customer_age text NOT NULL,
    customer_email text NOT NULL,
    customer_country text NOT NULL,
    customer_postal_code text NOT NULL,
    customer_pet_type text NOT NULL,
    customer_pet_name text NOT NULL,
    customer_pet_breed text NOT NULL,
    seller_first_name text NOT NULL,
    seller_last_name text NOT NULL,
    seller_email text NOT NULL,
    seller_country text NOT NULL,
    seller_postal_code text NOT NULL,
    product_name text NOT NULL,
    product_category text NOT NULL,
    product_price text NOT NULL,
    product_quantity text NOT NULL,
    sale_date text NOT NULL,
    sale_customer_id text NOT NULL,
    sale_seller_id text NOT NULL,
    sale_product_id text NOT NULL,
    sale_quantity text NOT NULL,
    sale_total_price text NOT NULL,
    store_name text NOT NULL,
    store_location text NOT NULL,
    store_city text NOT NULL,
    store_state text NOT NULL,
    store_country text NOT NULL,
    store_phone text NOT NULL,
    store_email text NOT NULL,
    pet_category text NOT NULL,
    product_weight text NOT NULL,
    product_color text NOT NULL,
    product_size text NOT NULL,
    product_brand text NOT NULL,
    product_material text NOT NULL,
    product_description text NOT NULL,
    product_rating text NOT NULL,
    product_reviews text NOT NULL,
    product_release_date text NOT NULL,
    product_expiry_date text NOT NULL,
    supplier_name text NOT NULL,
    supplier_contact text NOT NULL,
    supplier_email text NOT NULL,
    supplier_phone text NOT NULL,
    supplier_address text NOT NULL,
    supplier_city text NOT NULL,
    supplier_country text NOT NULL,
    PRIMARY KEY (source_file, id)
);

CREATE SCHEMA report;
CREATE VIEW report.sales AS
SELECT source_file, id, to_date(sale_date, 'MM/DD/YYYY') AS sold_on,
       sale_total_price::numeric(12,2) AS revenue, sale_quantity::integer AS units,
       product_name || ' · ' || product_brand AS product, product_category,
       product_price::numeric(12,2) AS price, product_rating::numeric AS rating,
       product_reviews::integer AS reviews,
       customer_email AS customer, customer_first_name || ' ' || customer_last_name AS full_name,
       customer_country, store_name, store_country, store_city, supplier_name, supplier_country
FROM sales_raw;

-- Доступ Metabase к аналитике только на чтение.
CREATE ROLE viewer LOGIN PASSWORD 'LabViewer2026';
GRANT USAGE ON SCHEMA report TO viewer;
GRANT SELECT ON ALL TABLES IN SCHEMA report TO viewer;
ALTER DEFAULT PRIVILEGES IN SCHEMA report GRANT SELECT ON TABLES TO viewer;
