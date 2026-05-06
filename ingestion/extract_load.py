import os
import pandas as pd
from datetime import datetime
from typing import Dict, List
from utils import get_pg_connection, get_duck_connection, setup_duckdb_schemas, log_run_stats

PK_MAP = {
    'customers': ['customer_id'],
    'sellers': ['seller_id'],
    'products': ['product_id'],
    'geolocation': ['geolocation_zip_code_prefix'],
    'product_category_translation': ['product_category_name'],
    'orders': ['order_id'],
    'order_items': ['order_id', 'order_item_id'],
    'order_payments': ['order_id', 'payment_sequential'],
    'order_reviews': ['review_id', 'order_id'],
    # Marketing funnel
    'marketing_qualified_leads': ['mql_id'],
    'closed_deals': ['mql_id'],
}

def get_watermark(duck_conn, table_name: str) -> datetime:
    res = duck_conn.execute(f"SELECT last_watermark FROM meta.ingestion_watermarks WHERE table_name = '{table_name}'").fetchone()
    if res and res[0]:
        return res[0]
    return datetime(2016, 1, 1)

def update_watermark(duck_conn, table_name: str, watermark: datetime, rows_loaded: int) -> None:
    now = datetime.now()
    duck_conn.execute(f"""
        INSERT INTO meta.ingestion_watermarks (table_name, last_watermark, last_run_at, rows_loaded)
        VALUES ('{table_name}', '{watermark}', '{now}', {rows_loaded})
        ON CONFLICT (table_name) DO UPDATE SET
            last_watermark = EXCLUDED.last_watermark,
            last_run_at = EXCLUDED.last_run_at,
            rows_loaded = EXCLUDED.rows_loaded
    """)

def extract_orders_batch(pg_conn, since: datetime) -> pd.DataFrame:
    query = f"""
        SELECT * FROM olist_raw.orders
        WHERE order_purchase_timestamp > '{since}'
        ORDER BY order_purchase_timestamp ASC
    """
    return pd.read_sql(query, pg_conn)

def extract_dependent_dims(pg_conn, order_ids: List[str]) -> Dict[str, pd.DataFrame]:
    if not order_ids:
        return {}
        
    # Formatting list for SQL IN clause
    oids_str = "','".join(order_ids)
    in_clause = f"('{oids_str}')"
    
    # 1. Facts that depend on order_id
    items_df = pd.read_sql(f"SELECT * FROM olist_raw.order_items WHERE order_id IN {in_clause}", pg_conn)
    payments_df = pd.read_sql(f"SELECT * FROM olist_raw.order_payments WHERE order_id IN {in_clause}", pg_conn)
    reviews_df = pd.read_sql(f"SELECT * FROM olist_raw.order_reviews WHERE order_id IN {in_clause}", pg_conn)
    
    # Get IDs for Dims
    customer_ids = pd.read_sql(f"SELECT DISTINCT customer_id FROM olist_raw.orders WHERE order_id IN {in_clause}", pg_conn)['customer_id'].tolist()
    product_ids = items_df['product_id'].unique().tolist()
    seller_ids = items_df['seller_id'].unique().tolist()
    
    # 2. Extract Dims
    customers_df = pd.DataFrame()
    if customer_ids:
        c_in = f"('{'`,`'.join(customer_ids)}')" if len(customer_ids) == 1 else "','".join(customer_ids)
        c_in_clause = f"('{c_in}')" if len(customer_ids) > 1 else f"('{customer_ids[0]}')"
        customers_df = pd.read_sql(f"SELECT * FROM olist_raw.customers WHERE customer_id IN {c_in_clause}", pg_conn)
        
    products_df = pd.DataFrame()
    if product_ids:
        p_in = "','".join(product_ids)
        products_df = pd.read_sql(f"SELECT * FROM olist_raw.products WHERE product_id IN ('{p_in}')", pg_conn)
        
    sellers_df = pd.DataFrame()
    if seller_ids:
        s_in = "','".join(seller_ids)
        sellers_df = pd.read_sql(f"SELECT * FROM olist_raw.sellers WHERE seller_id IN ('{s_in}')", pg_conn)

    # Geolocation based on customer and seller zip codes
    zip_codes = set()
    if not customers_df.empty:
        zip_codes.update(customers_df['customer_zip_code_prefix'].dropna().tolist())
    if not sellers_df.empty:
        zip_codes.update(sellers_df['seller_zip_code_prefix'].dropna().tolist())
        
    geo_df = pd.DataFrame()
    if zip_codes:
        z_in = "','".join(zip_codes)
        geo_df = pd.read_sql(f"SELECT * FROM olist_raw.geolocation WHERE geolocation_zip_code_prefix IN ('{z_in}')", pg_conn)

    # Product category translation based on products
    translation_df = pd.DataFrame()
    if not products_df.empty:
        categories = products_df['product_category_name'].dropna().unique().tolist()
        if categories:
            cat_in = "','".join(categories)
            translation_df = pd.read_sql(f"SELECT * FROM olist_raw.product_category_translation WHERE product_category_name IN ('{cat_in}')", pg_conn)

    return {
        'order_items': items_df,
        'order_payments': payments_df,
        'order_reviews': reviews_df,
        'customers': customers_df,
        'products': products_df,
        'sellers': sellers_df,
        'geolocation': geo_df,
        'product_category_translation': translation_df
    }

def load_to_duckdb(duck_conn, schema: str, table: str, df: pd.DataFrame, mode: str) -> int:
    if df.empty:
        return 0
        
    duck_conn.execute(f"CREATE TABLE IF NOT EXISTS {schema}.{table} AS SELECT * FROM df WHERE 1=0")
    duck_conn.register('temp_df', df)
    
    if mode == 'upsert' and table in PK_MAP:
        pk_cols = PK_MAP[table]
        # Construct DELETE query
        conditions = []
        for pk in pk_cols:
            conditions.append(f"{table}.{pk} = temp_df.{pk}")
            
        join_cond = " AND ".join(conditions)
        duck_conn.execute(f"""
            DELETE FROM {schema}.{table}
            WHERE EXISTS (
                SELECT 1 FROM temp_df WHERE {join_cond}
            )
        """)
        
    duck_conn.execute(f"INSERT INTO {schema}.{table} SELECT * FROM temp_df")
    duck_conn.unregister('temp_df')
    return len(df)

def extract_marketing_tables(pg_conn, since_mql: datetime, since_deals: datetime) -> Dict[str, pd.DataFrame]:
    """
    Extract marketing_qualified_leads and closed_deals incrementally.
    MQL uses first_contact_date, closed_deals uses won_date.
    """
    mql_df = pd.read_sql(
        f"SELECT * FROM olist_raw.marketing_qualified_leads "
        f"WHERE first_contact_date > '{since_mql.date()}' ORDER BY first_contact_date ASC",
        pg_conn
    )
    deals_df = pd.read_sql(
        f"SELECT * FROM olist_raw.closed_deals "
        f"WHERE won_date > '{since_deals}' ORDER BY won_date ASC",
        pg_conn
    )
    return {'marketing_qualified_leads': mql_df, 'closed_deals': deals_df}


def run_incremental_load() -> dict:
    start_time = datetime.now()
    stats = {'rows_loaded': {}}
    
    pg_conn = get_pg_connection()
    duck_conn = get_duck_connection()
    
    try:
        setup_duckdb_schemas(duck_conn)
        
        last_watermark = get_watermark(duck_conn, 'orders')
        print(f"[INFO] Using watermark for orders: {last_watermark}")
        
        orders_df = extract_orders_batch(pg_conn, last_watermark)
        rows_loaded = len(orders_df)
        stats['rows_loaded']['orders'] = rows_loaded
        
        if rows_loaded > 0:
            print(f"[INFO] Extracted {rows_loaded} new orders.")
            order_ids = orders_df['order_id'].tolist()
            
            dims = extract_dependent_dims(pg_conn, order_ids)
            
            # Load orders (Append)
            load_to_duckdb(duck_conn, 'raw_olist', 'orders', orders_df, 'append')
            
            # Load facts (Append)
            for fact_table in ['order_items', 'order_payments', 'order_reviews']:
                df = dims.get(fact_table, pd.DataFrame())
                loaded = load_to_duckdb(duck_conn, 'raw_olist', fact_table, df, 'append')
                stats['rows_loaded'][fact_table] = loaded
                
            # Load dims (Upsert)
            for dim_table in ['customers', 'products', 'sellers', 'geolocation', 'product_category_translation']:
                df = dims.get(dim_table, pd.DataFrame())
                loaded = load_to_duckdb(duck_conn, 'raw_olist', dim_table, df, 'upsert')
                stats['rows_loaded'][dim_table] = loaded
                
            new_watermark = orders_df['order_purchase_timestamp'].max()
            # If there's NaT or null in order_purchase_timestamp, fallback to now
            if pd.isna(new_watermark):
                new_watermark = datetime.now()
                
            update_watermark(duck_conn, 'orders', new_watermark, rows_loaded)
            print(f"[INFO] Updated watermark to {new_watermark}")
        else:
            print("[INFO] No new orders found.")
            for t in PK_MAP.keys():
                if t not in ('orders', 'marketing_qualified_leads', 'closed_deals'):
                    stats['rows_loaded'][t] = 0

        # ── Marketing funnel incremental load ─────────────────────────────────
        since_mql   = get_watermark(duck_conn, 'marketing_qualified_leads')
        since_deals = get_watermark(duck_conn, 'closed_deals')
        print(f"[INFO] MQL watermark: {since_mql} | Deals watermark: {since_deals}")

        mkt_tables = extract_marketing_tables(pg_conn, since_mql, since_deals)

        for tbl_name, df in mkt_tables.items():
            loaded = load_to_duckdb(duck_conn, 'raw_olist', tbl_name, df, 'upsert')
            stats['rows_loaded'][tbl_name] = loaded
            print(f"[INFO] Loaded {loaded} rows into raw_olist.{tbl_name}")

        # Update watermarks for marketing tables
        mql_df   = mkt_tables['marketing_qualified_leads']
        deals_df = mkt_tables['closed_deals']

        if not mql_df.empty:
            new_mql_wm = pd.to_datetime(mql_df['first_contact_date'].max())
            if pd.notna(new_mql_wm):
                update_watermark(duck_conn, 'marketing_qualified_leads', new_mql_wm, len(mql_df))

        if not deals_df.empty:
            new_deals_wm = deals_df['won_date'].max()
            if pd.notna(new_deals_wm):
                update_watermark(duck_conn, 'closed_deals', new_deals_wm, len(deals_df))
            
    finally:
        pg_conn.close()
        duck_conn.close()
        
    stats['execution_time_seconds'] = (datetime.now() - start_time).total_seconds()
    log_run_stats(stats)
    print(f"[INFO] Incremental load finished in {stats['execution_time_seconds']:.2f} seconds.")
    return stats


if __name__ == "__main__":
    run_incremental_load()
