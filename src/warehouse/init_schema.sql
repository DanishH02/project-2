-- Schema per il Data Warehouse
-- Design: Star Schema ottimizzato per analytics

-- Dimension Tables
CREATE TABLE IF NOT EXISTS dim_customers (
    customer_key SERIAL PRIMARY KEY,
    customer_id INTEGER UNIQUE NOT NULL,
    email VARCHAR(255),
    name VARCHAR(255),
    phone VARCHAR(50),
    address TEXT,
    is_current BOOLEAN DEFAULT TRUE,
    effective_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    expiration_date TIMESTAMP DEFAULT '9999-12-31'::TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_products (
    product_key SERIAL PRIMARY KEY,
    product_id INTEGER UNIQUE NOT NULL,
    sku VARCHAR(100),
    name VARCHAR(255),
    description TEXT,
    price DECIMAL(10, 2),
    category VARCHAR(100),
    is_current BOOLEAN DEFAULT TRUE,
    effective_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    expiration_date TIMESTAMP DEFAULT '9999-12-31'::TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL,
    day_of_week INTEGER,
    day_name VARCHAR(20),
    day_of_month INTEGER,
    day_of_year INTEGER,
    week_of_year INTEGER,
    month INTEGER,
    month_name VARCHAR(20),
    quarter INTEGER,
    year INTEGER,
    is_weekend BOOLEAN
);

-- Fact Tables
CREATE TABLE IF NOT EXISTS fact_orders (
    fact_order_key SERIAL PRIMARY KEY,
    order_id INTEGER NOT NULL,
    customer_key INTEGER REFERENCES dim_customers(customer_key),
    order_date_key INTEGER REFERENCES dim_date(date_key),
    order_timestamp TIMESTAMP,
    status VARCHAR(50),
    total_amount DECIMAL(10, 2),
    item_count INTEGER,
    event_type VARCHAR(20), -- insert, update, delete
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_order_items (
    fact_order_item_key SERIAL PRIMARY KEY,
    order_item_id INTEGER NOT NULL,
    order_id INTEGER NOT NULL,
    product_key INTEGER REFERENCES dim_products(product_key),
    order_date_key INTEGER REFERENCES dim_date(date_key),
    quantity INTEGER,
    unit_price DECIMAL(10, 2),
    subtotal DECIMAL(10, 2),
    event_type VARCHAR(20),
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Aggregation Tables per performance
CREATE TABLE IF NOT EXISTS agg_daily_sales (
    date_key INTEGER PRIMARY KEY REFERENCES dim_date(date_key),
    total_orders INTEGER DEFAULT 0,
    total_revenue DECIMAL(15, 2) DEFAULT 0,
    total_items_sold INTEGER DEFAULT 0,
    unique_customers INTEGER DEFAULT 0,
    avg_order_value DECIMAL(10, 2),
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS agg_product_performance (
    product_key INTEGER PRIMARY KEY REFERENCES dim_products(product_key),
    total_quantity_sold INTEGER DEFAULT 0,
    total_revenue DECIMAL(15, 2) DEFAULT 0,
    order_count INTEGER DEFAULT 0,
    last_sold_date TIMESTAMP,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indici per performance query
CREATE INDEX idx_fact_orders_customer_key ON fact_orders(customer_key);
CREATE INDEX idx_fact_orders_date_key ON fact_orders(order_date_key);
CREATE INDEX idx_fact_orders_status ON fact_orders(status);
CREATE INDEX idx_fact_order_items_product_key ON fact_order_items(product_key);
CREATE INDEX idx_fact_order_items_order_id ON fact_order_items(order_id);

-- View per analisi
CREATE OR REPLACE VIEW vw_order_analytics AS
SELECT 
    fo.order_id,
    fo.order_timestamp,
    dc.name as customer_name,
    dc.email as customer_email,
    fo.status,
    fo.total_amount,
    fo.item_count,
    dd.full_date,
    dd.month_name,
    dd.year
FROM fact_orders fo
JOIN dim_customers dc ON fo.customer_key = dc.customer_key
JOIN dim_date dd ON fo.order_date_key = dd.date_key
WHERE dc.is_current = TRUE;

CREATE OR REPLACE VIEW vw_product_sales AS
SELECT 
    dp.sku,
    dp.name as product_name,
    dp.category,
    foi.quantity,
    foi.unit_price,
    foi.subtotal,
    dd.full_date
FROM fact_order_items foi
JOIN dim_products dp ON foi.product_key = dp.product_key
JOIN dim_date dd ON foi.order_date_key = dd.date_key
WHERE dp.is_current = TRUE;

