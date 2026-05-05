import os
import time
import csv
import psycopg2
import pandas as pd
from datetime import datetime, timedelta


POSTGRES_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'postgres'),
    'port': os.getenv('POSTGRES_PORT', '5433'),
    'user': os.getenv('POSTGRES_USER', 'dataplatform'),
    'password': os.getenv('POSTGRES_PASSWORD', 'dataplatform123'),
    'database': os.getenv('POSTGRES_DB', 'products_db')
}
BATCH_INTERVAL = int(os.getenv('BATCH_INTERVAL', '300'))  # Default 5 minutes


def wait_for_postgres():
    max_retries = 30
    retry_count = 0

    while retry_count < max_retries:
        try:
            conn = psycopg2.connect(**POSTGRES_CONFIG)
            conn.close()
            print("✓ PostgreSQL is ready!")
            return True
        except Exception as e:
            retry_count += 1
            print(f"Waiting for PostgreSQL... ({retry_count}/{max_retries})")
            time.sleep(2)

    return False


def generate_analytics_report(conn):
    try:
        cursor = conn.cursor()

        # 1. Most searched products (last 24 hours)
        cursor.execute("""
            SELECT product_name, SUM(search_count) as total_searches
            FROM user_searches
            WHERE created_at > NOW() - INTERVAL '24 hours'
            GROUP BY product_name
            ORDER BY total_searches DESC
            LIMIT 10
        """)
        top_searches = cursor.fetchall()

        print("\n📊 Top 10 Most Searched Products (Last 24 hours):")
        for idx, (product, count) in enumerate(top_searches, 1):
            print(f"  {idx}. {product}: {count} searches")

        # 2. Products with most price changes
        cursor.execute("""
            SELECT p.product_name, p.store, COUNT(ph.id) as changes
            FROM price_history ph
            JOIN products p ON ph.product_id = p.id
            WHERE ph.changed_at > NOW() - INTERVAL '24 hours'
            GROUP BY p.product_name, p.store
            ORDER BY changes DESC
            LIMIT 10
        """)
        volatile_products = cursor.fetchall()

        print("\n📈 Most Volatile Products (Last 24 hours):")
        for idx, (product, store, changes) in enumerate(volatile_products, 1):
            print(f"  {idx}. {product} at {store}: {changes} price changes")

        # 3. Average price by category
        cursor.execute("""
            SELECT category, AVG(price) as avg_price, MIN(price) as min_price, MAX(price) as max_price
            FROM products
            GROUP BY category
            ORDER BY avg_price DESC
        """)
        category_stats = cursor.fetchall()

        print("\n💰 Price Statistics by Category:")
        for category, avg_price, min_price, max_price in category_stats:
            print(f"  {category}: Avg ${avg_price:.2f} | Min ${min_price:.2f} | Max ${max_price:.2f}")

        # 4. Most popular stores
        cursor.execute("""
            SELECT store, COUNT(*) as product_count, AVG(price) as avg_price
            FROM products
            GROUP BY store
            ORDER BY product_count DESC
        """)
        store_stats = cursor.fetchall()

        print("\n🏪 Store Statistics:")
        for store, count, avg_price in store_stats:
            print(f"  {store}: {count} products | Avg price ${avg_price:.2f}")

        # 5. Shopping list statistics
        cursor.execute("""
            SELECT 
                COUNT(*) as total_items,
                COUNT(*) FILTER (WHERE purchased = TRUE) as purchased_items,
                SUM(price) as total_value,
                SUM(price) FILTER (WHERE purchased = TRUE) as purchased_value
            FROM shopping_list
            WHERE created_at > NOW() - INTERVAL '24 hours'
        """)
        list_stats = cursor.fetchone()

        print("\n🛒 Shopping List Activity (Last 24 hours):")
        if list_stats and list_stats[0] > 0:
            total, purchased, total_val, purch_val = list_stats
            print(f"  Total items added: {total}")
            print(f"  Items purchased: {purchased}")
            print(f"  Total value: ${total_val:.2f}")
            print(f"  Purchased value: ${purch_val:.2f if purch_val else 0:.2f}")
        else:
            print("  No activity in the last 24 hours")

        cursor.close()

    except Exception as e:
        print(f"Error generating analytics report: {e}")


def cleanup_old_data(conn):
    try:
        cursor = conn.cursor()

        # Delete old user searches (older than 7 days)
        cursor.execute("""
            DELETE FROM user_searches
            WHERE created_at < NOW() - INTERVAL '7 days'
        """)
        deleted_searches = cursor.rowcount

        # Delete old price history (older than 30 days)
        cursor.execute("""
            DELETE FROM price_history
            WHERE changed_at < NOW() - INTERVAL '30 days'
        """)
        deleted_history = cursor.rowcount

        # Delete old shopping lists (older than 30 days and purchased)
        cursor.execute("""
            DELETE FROM shopping_list
            WHERE purchased = TRUE AND updated_at < NOW() - INTERVAL '30 days'
        """)
        deleted_lists = cursor.rowcount

        conn.commit()
        cursor.close()

        print(f"\n🧹 Cleanup completed:")
        print(f"  Deleted {deleted_searches} old search records")
        print(f"  Deleted {deleted_history} old price history records")
        print(f"  Deleted {deleted_lists} old shopping list items")

    except Exception as e:
        print(f"Error during cleanup: {e}")
        conn.rollback()


def export_data_to_csv(conn):
    try:
        # Export products to CSV
        query = "SELECT * FROM products"
        df = pd.read_sql_query(query, conn)
        df.to_csv('/app/data/products_export.csv', index=False)
        print(f"✓ Exported {len(df)} products to CSV")

        # Export price history
        query = """
            SELECT ph.*, p.product_name, p.store
            FROM price_history ph
            JOIN products p ON ph.product_id = p.id
            WHERE ph.changed_at > NOW() - INTERVAL '7 days'
        """
        df = pd.read_sql_query(query, conn)
        if not df.empty:
            df.to_csv('/app/data/price_history_export.csv', index=False)
            print(f"✓ Exported {len(df)} price history records to CSV")

    except Exception as e:
        print(f"Error exporting data: {e}")


def main():
    print("🚀 Starting Batch Processor Service...")

    # Wait for PostgreSQL
    if not wait_for_postgres():
        print("❌ Failed to connect to PostgreSQL")
        return

    # Create database connection
    conn = psycopg2.connect(**POSTGRES_CONFIG)

    print(f"✓ Batch Processor initialized (interval: {BATCH_INTERVAL} seconds)")
    print("📊 Starting batch processing...")

    try:
        while True:
            print(f"\n{'=' * 60}")
            print(f"Batch Processing Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print(f"{'=' * 60}")

            # Generate analytics report
            generate_analytics_report(conn)

            # Cleanup old data
            cleanup_old_data(conn)

            # Export data to CSV
            export_data_to_csv(conn)

            print(f"\n✓ Batch processing completed. Next run in {BATCH_INTERVAL} seconds...")

            # Wait for next batch interval
            time.sleep(BATCH_INTERVAL)

    except KeyboardInterrupt:
        print("\nShutting down batch processor...")
    except Exception as e:
        print(f"Error in batch processor: {e}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()