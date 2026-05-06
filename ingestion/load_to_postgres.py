import os
import json
import psycopg2
import psycopg2.extras
from config import POSTGRES_SOURCE, RAW_CSV_DIR

# Define table schemas
DDL_STATEMENTS = """
CREATE SCHEMA IF NOT EXISTS olist_raw;

DROP TABLE IF EXISTS olist_raw.order_reviews CASCADE;
DROP TABLE IF EXISTS olist_raw.order_payments CASCADE;
DROP TABLE IF EXISTS olist_raw.order_items CASCADE;
DROP TABLE IF EXISTS olist_raw.orders CASCADE;
DROP TABLE IF EXISTS olist_raw.products CASCADE;
DROP TABLE IF EXISTS olist_raw.geolocation CASCADE;
DROP TABLE IF EXISTS olist_raw.sellers CASCADE;
DROP TABLE IF EXISTS olist_raw.customers CASCADE;
DROP TABLE IF EXISTS olist_raw.product_category_translation CASCADE;
DROP TABLE IF EXISTS olist_raw.closed_deals CASCADE;
DROP TABLE IF EXISTS olist_raw.marketing_qualified_leads CASCADE;

CREATE TABLE olist_raw.customers (
    customer_id VARCHAR(50) PRIMARY KEY,
    customer_unique_id VARCHAR(50) NOT NULL,
    customer_zip_code_prefix VARCHAR(10),
    customer_city VARCHAR(100),
    customer_state CHAR(2),
    _loaded_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE olist_raw.sellers (
    seller_id VARCHAR(50) PRIMARY KEY,
    seller_zip_code_prefix VARCHAR(10),
    seller_city VARCHAR(100),
    seller_state CHAR(2),
    _loaded_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE olist_raw.products (
    product_id VARCHAR(50) PRIMARY KEY,
    product_category_name VARCHAR(100),
    product_name_length INTEGER,
    product_description_length INTEGER,
    product_photos_qty INTEGER,
    product_weight_g FLOAT,
    product_length_cm FLOAT,
    product_height_cm FLOAT,
    product_width_cm FLOAT,
    _loaded_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE olist_raw.orders (
    order_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    order_status VARCHAR(20) NOT NULL,
    order_purchase_timestamp TIMESTAMP,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    _loaded_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE olist_raw.order_items (
    order_id VARCHAR(50) NOT NULL,
    order_item_id INTEGER NOT NULL,
    product_id VARCHAR(50) NOT NULL,
    seller_id VARCHAR(50) NOT NULL,
    shipping_limit_date TIMESTAMP,
    price NUMERIC(10,2),
    freight_value NUMERIC(10,2),
    _loaded_at TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE olist_raw.order_payments (
    order_id VARCHAR(50) NOT NULL,
    payment_sequential INTEGER NOT NULL,
    payment_type VARCHAR(30),
    payment_installments INTEGER,
    payment_value NUMERIC(10,2),
    _loaded_at TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (order_id, payment_sequential)
);

CREATE TABLE olist_raw.order_reviews (
    review_id VARCHAR(50) NOT NULL,
    order_id VARCHAR(50) NOT NULL,
    review_score INTEGER CHECK (review_score BETWEEN 1 AND 5),
    review_comment_title VARCHAR(255),
    review_comment_message TEXT,
    review_creation_date TIMESTAMP,
    review_answer_timestamp TIMESTAMP,
    _loaded_at TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (review_id, order_id)
);

CREATE TABLE olist_raw.geolocation (
    geolocation_zip_code_prefix VARCHAR(10),
    geolocation_lat FLOAT,
    geolocation_lng FLOAT,
    geolocation_city VARCHAR(100),
    geolocation_state CHAR(2),
    _loaded_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE olist_raw.product_category_translation (
    product_category_name VARCHAR(100) PRIMARY KEY,
    product_category_name_english VARCHAR(100),
    _loaded_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE olist_raw.marketing_qualified_leads (
    mql_id VARCHAR(50) PRIMARY KEY,
    first_contact_date DATE,
    landing_page_id VARCHAR(50),
    origin VARCHAR(50),
    _loaded_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE olist_raw.closed_deals (
    mql_id VARCHAR(50) NOT NULL,
    seller_id VARCHAR(50),
    sdr_id VARCHAR(50),
    sr_id VARCHAR(50),
    won_date TIMESTAMP,
    business_segment VARCHAR(100),
    lead_type VARCHAR(50),
    lead_behaviour_profile VARCHAR(100),
    has_company VARCHAR(10),
    has_gtin VARCHAR(10),
    average_stock VARCHAR(20),
    business_type VARCHAR(50),
    declared_product_catalog_size FLOAT,
    declared_monthly_revenue FLOAT,
    _loaded_at TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (mql_id)
);
"""

FILE_TABLE_MAP = [
    ("olist_customers_dataset.csv", "customers"),
    ("olist_sellers_dataset.csv", "sellers"),
    ("olist_geolocation_dataset.csv", "geolocation"),
    ("olist_products_dataset.csv", "products"),
    ("product_category_name_translation.csv", "product_category_translation"),
    ("olist_orders_dataset.csv", "orders"),
    ("olist_order_items_dataset.csv", "order_items"),
    ("olist_order_payments_dataset.csv", "order_payments"),
    ("olist_order_reviews_dataset.csv", "order_reviews"),
    # Marketing funnel tables
    ("olist_marketing_qualified_leads_dataset.csv", "marketing_qualified_leads"),
    ("olist_closed_deals_dataset.csv", "closed_deals"),
]

ORPHAN_DELETE_QUERIES = {
    "order_items_missing_order": "DELETE FROM olist_raw.order_items WHERE order_id NOT IN (SELECT order_id FROM olist_raw.orders);",
    "order_items_missing_product": "DELETE FROM olist_raw.order_items WHERE product_id NOT IN (SELECT product_id FROM olist_raw.products);",
    "order_items_missing_seller": "DELETE FROM olist_raw.order_items WHERE seller_id NOT IN (SELECT seller_id FROM olist_raw.sellers);",
    "order_payments_missing_order": "DELETE FROM olist_raw.order_payments WHERE order_id NOT IN (SELECT order_id FROM olist_raw.orders);",
    "order_reviews_missing_order": "DELETE FROM olist_raw.order_reviews WHERE order_id NOT IN (SELECT order_id FROM olist_raw.orders);",
    "orders_missing_customer": "DELETE FROM olist_raw.orders WHERE customer_id NOT IN (SELECT customer_id FROM olist_raw.customers);"
}

FK_INDEX_STATEMENTS = """
ALTER TABLE olist_raw.orders 
    ADD CONSTRAINT fk_orders_customers FOREIGN KEY (customer_id) REFERENCES olist_raw.customers(customer_id);

ALTER TABLE olist_raw.order_items 
    ADD CONSTRAINT fk_items_orders FOREIGN KEY (order_id) REFERENCES olist_raw.orders(order_id),
    ADD CONSTRAINT fk_items_products FOREIGN KEY (product_id) REFERENCES olist_raw.products(product_id),
    ADD CONSTRAINT fk_items_sellers FOREIGN KEY (seller_id) REFERENCES olist_raw.sellers(seller_id);

ALTER TABLE olist_raw.order_payments 
    ADD CONSTRAINT fk_payments_orders FOREIGN KEY (order_id) REFERENCES olist_raw.orders(order_id);

ALTER TABLE olist_raw.order_reviews 
    ADD CONSTRAINT fk_reviews_orders FOREIGN KEY (order_id) REFERENCES olist_raw.orders(order_id);

CREATE INDEX idx_orders_customer_id ON olist_raw.orders(customer_id);
CREATE INDEX idx_orders_purchase_ts ON olist_raw.orders(order_purchase_timestamp);
CREATE INDEX idx_order_items_order_id ON olist_raw.order_items(order_id);
CREATE INDEX idx_order_items_seller_id ON olist_raw.order_items(seller_id);
CREATE INDEX idx_order_items_product_id ON olist_raw.order_items(product_id);
CREATE INDEX idx_geolocation_zip ON olist_raw.geolocation(geolocation_zip_code_prefix);
"""

def main():
    conn = psycopg2.connect(**POSTGRES_SOURCE)
    conn.autocommit = True
    cursor = conn.cursor()

    print("[INFO] Creating schema and tables...")
    cursor.execute(DDL_STATEMENTS)

    print("[INFO] Loading CSV files into PostgreSQL...")
    for filename, table_name in FILE_TABLE_MAP:
        filepath = os.path.join(RAW_CSV_DIR, filename)
        if not os.path.exists(filepath):
            print(f"[WARN] File not found: {filepath}")
            continue

        # Get column names from CSV to map to the table correctly
        # The copy_expert handles matching the csv columns
        with open(filepath, 'r', encoding='utf-8-sig') as f:
            header = f.readline().strip().replace('"', '')
            header = header.replace('lenght', 'length')
            
        # For COPY, we need to handle potential nulls, empty strings
        # PostgreSQL COPY command with CSV format treats empty unquoted strings as NULL by default
        copy_sql = f"""
            COPY olist_raw.{table_name} ({header}) 
            FROM STDIN 
            WITH CSV HEADER NULL AS ''
        """
        
        with open(filepath, 'r', encoding='utf-8-sig') as f:
            cursor.copy_expert(copy_sql, f)
            print(f"[INFO] Loaded {cursor.rowcount} rows into {table_name}")

    print("[INFO] Performing Data Quality checks and removing orphaned records...")
    dq_report = {}
    for name, query in ORPHAN_DELETE_QUERIES.items():
        cursor.execute(query)
        deleted_count = cursor.rowcount
        dq_report[name] = deleted_count
        print(f"[INFO] Orphaned records removed: {name}={deleted_count}")

    # Save report
    report_dir = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data")
    os.makedirs(report_dir, exist_ok=True)
    report_path = os.path.join(report_dir, "dq_report.json")
    with open(report_path, 'w') as f:
        json.dump(dq_report, f, indent=4)
    print(f"[INFO] DQ report saved to data/dq_report.json")

    print("[INFO] Adding Foreign Key constraints and Indexes...")
    cursor.execute(FK_INDEX_STATEMENTS)
    print("[INFO] FK constraints and Indexes added successfully")

    cursor.close()
    conn.close()
    print("[INFO] Done!")

if __name__ == "__main__":
    main()
