import os
import time
import json
import io
import psycopg2
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from minio import Minio
from minio.error import S3Error

# Configuration
POSTGRES_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'postgres'),
    'port': os.getenv('POSTGRES_PORT', '5433'),
    'user': os.getenv('POSTGRES_USER', 'dataplatform'),
    'password': os.getenv('POSTGRES_PASSWORD', 'dataplatform123'),
    'database': os.getenv('POSTGRES_DB', 'products_db')
}
MINIO_CONFIG = {
    'endpoint': os.getenv('MINIO_ENDPOINT', 'minio:9000'),
    'access_key': os.getenv('MINIO_ACCESS_KEY', 'minioadmin'),
    'secret_key': os.getenv('MINIO_SECRET_KEY', 'minioadmin123'),
    'secure': os.getenv('MINIO_SECURE', 'false').lower() == 'true'
}
BATCH_INTERVAL = int(os.getenv('BATCH_INTERVAL', '300'))


class EnhancedBatchProcessor:

    def __init__(self):
        self.conn = None
        self.minio_client = None
        self._wait_for_services()
        self._initialize_connections()

    def _wait_for_services(self):
        max_retries = 30
        retry_count = 0
        while retry_count < max_retries:
            try:
                conn = psycopg2.connect(**POSTGRES_CONFIG)
                conn.close()
                print("✓ PostgreSQL ready")
                break
            except:
                retry_count += 1
                print(f"Waiting for PostgreSQL... ({retry_count}/{max_retries})")
                time.sleep(2)

        retry_count = 0
        while retry_count < max_retries:
            try:
                client = Minio(
                    MINIO_CONFIG['endpoint'],
                    access_key=MINIO_CONFIG['access_key'],
                    secret_key=MINIO_CONFIG['secret_key'],
                    secure=MINIO_CONFIG['secure']
                )
                client.list_buckets()
                print("✓ MinIO ready")
                break
            except:
                retry_count += 1
                print(f"Waiting for MinIO... ({retry_count}/{max_retries})")
                time.sleep(2)

    def _initialize_connections(self):
        """Initialize database and MinIO connections"""
        self.conn = psycopg2.connect(**POSTGRES_CONFIG)
        self.minio_client = Minio(
            MINIO_CONFIG['endpoint'],
            access_key=MINIO_CONFIG['access_key'],
            secret_key=MINIO_CONFIG['secret_key'],
            secure=MINIO_CONFIG['secure']
        )
        print("✓ Connections initialized")

    def upload_to_lake(self, df, filename, zone='analytics'):
        try:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            object_name = f"{timestamp}/{filename}"

            # Convert to parquet
            buffer = io.BytesIO()
            df.to_parquet(buffer, index=False)
            buffer.seek(0)

            self.minio_client.put_object(
                zone,
                object_name,
                buffer,
                length=buffer.getbuffer().nbytes,
                content_type='application/parquet'
            )

            print(f"  ✓ Uploaded to s3://{zone}/{object_name}")
            return f"s3://{zone}/{object_name}"
        except Exception as e:
            print(f"  ⚠️ Failed to upload: {e}")
            return None

    def generate_product_analytics(self):
        print("\n📊 PRODUCT ANALYTICS")
        print("=" * 60)

        query = """
        SELECT 
            p.product_name,
            p.category,
            p.source_dataset,
            COUNT(DISTINCT p.store) as store_count,
            AVG(p.price) as avg_price,
            MIN(p.price) as min_price,
            MAX(p.price) as max_price,
            STDDEV(p.price) as price_stddev,
            MAX(p.price) - MIN(p.price) as price_range,
            COUNT(ph.id) as price_changes,
            COUNT(w.id) as watchlist_count,
            COUNT(sl.id) as shopping_list_count
        FROM products p
        LEFT JOIN price_history ph ON p.id = ph.product_id 
            AND ph.changed_at > NOW() - INTERVAL '7 days'
        LEFT JOIN watchlist w ON p.id = w.product_id
        LEFT JOIN shopping_list sl ON p.id = sl.product_id
        GROUP BY p.product_name, p.category, p.source_dataset
        ORDER BY watchlist_count DESC, avg_price DESC
        """

        df = pd.read_sql_query(query, self.conn)

        # Calculate additional metrics
        df['price_volatility'] = (df['price_stddev'] / df['avg_price'] * 100).round(2)
        df['avg_price'] = df['avg_price'].round(2)
        df['min_price'] = df['min_price'].round(2)
        df['max_price'] = df['max_price'].round(2)
        df['price_range'] = df['price_range'].round(2)

        # Display top products
        print("\nTop 10 Most Watched Products:")
        top_watched = df.nlargest(10, 'watchlist_count')[
            ['product_name', 'category', 'avg_price', 'watchlist_count']
        ]
        print(top_watched.to_string(index=False))

        print("\nMost Volatile Products (by price std deviation):")
        volatile = df.nlargest(10, 'price_volatility')[
            ['product_name', 'avg_price', 'price_stddev', 'price_volatility']
        ]
        print(volatile.to_string(index=False))

        # Upload to lake
        self.upload_to_lake(df, 'product_analytics.parquet')

        return df

    def generate_category_analytics(self):
        """Category-level analytics"""
        print("\n📊 CATEGORY ANALYTICS")
        print("=" * 60)

        query = """
        SELECT 
            category,
            COUNT(DISTINCT product_name) as unique_products,
            COUNT(DISTINCT store) as stores_offering,
            AVG(price) as avg_price,
            MIN(price) as min_price,
            MAX(price) as max_price,
            STDDEV(price) as price_stddev,
            PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY price) as price_p25,
            PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY price) as price_median,
            PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY price) as price_p75,
            COUNT(*) as total_listings
        FROM products
        GROUP BY category
        ORDER BY avg_price DESC
        """

        df = pd.read_sql_query(query, self.conn)

        # Round prices
        price_cols = ['avg_price', 'min_price', 'max_price', 'price_stddev',
                      'price_p25', 'price_median', 'price_p75']
        for col in price_cols:
            df[col] = df[col].round(2)

        print("\nCategory Statistics:")
        print(df.to_string(index=False))

        # Upload to lake
        self.upload_to_lake(df, 'category_analytics.parquet')

        return df

    def generate_store_analytics(self):
        """Store-level analytics"""
        print("\n🏪 STORE ANALYTICS")
        print("=" * 60)

        query = """
        SELECT 
            store,
            COUNT(DISTINCT product_name) as product_count,
            COUNT(DISTINCT category) as category_count,
            AVG(price) as avg_price,
            MIN(price) as min_price,
            MAX(price) as max_price,
            STDDEV(price) as price_stddev,
            COUNT(sl.id) as shopping_list_adds,
            source_dataset
        FROM products p
        LEFT JOIN shopping_list sl ON p.id = sl.product_id
        GROUP BY store, source_dataset
        ORDER BY product_count DESC, avg_price ASC
        """

        df = pd.read_sql_query(query, self.conn)

        # Round prices
        price_cols = ['avg_price', 'min_price', 'max_price', 'price_stddev']
        for col in price_cols:
            df[col] = df[col].round(2)

        print("\nStore Rankings:")
        print(df.to_string(index=False))

        # Upload to lake
        self.upload_to_lake(df, 'store_analytics.parquet')

        return df

    def generate_price_trends(self):
        """Price trend analysis"""
        print("\n📈 PRICE TRENDS")
        print("=" * 60)

        query = """
        SELECT 
            p.product_name,
            p.store,
            p.category,
            ph.old_price,
            ph.new_price,
            ph.new_price - ph.old_price as price_change,
            (ph.new_price - ph.old_price) / ph.old_price * 100 as price_change_pct,
            ph.changed_at
        FROM price_history ph
        JOIN products p ON ph.product_id = p.id
        WHERE ph.changed_at > NOW() - INTERVAL '7 days'
        ORDER BY ph.changed_at DESC
        LIMIT 100
        """

        df = pd.read_sql_query(query, self.conn)

        if len(df) > 0:
            df['price_change'] = df['price_change'].round(2)
            df['price_change_pct'] = df['price_change_pct'].round(2)

            print(f"\nTotal Price Changes (Last 7 Days): {len(df)}")
            print(f"Price Increases: {len(df[df['price_change'] > 0])}")
            print(f"Price Decreases: {len(df[df['price_change'] < 0])}")
            print(f"Average Change: ${df['price_change'].mean():.2f} ({df['price_change_pct'].mean():.2f}%)")

            print("\nBiggest Price Drops:")
            drops = df.nsmallest(5, 'price_change')[
                ['product_name', 'store', 'old_price', 'new_price', 'price_change_pct']
            ]
            print(drops.to_string(index=False))

            print("\nBiggest Price Increases:")
            increases = df.nlargest(5, 'price_change')[
                ['product_name', 'store', 'old_price', 'new_price', 'price_change_pct']
            ]
            print(increases.to_string(index=False))

            # Upload to lake
            self.upload_to_lake(df, 'price_trends.parquet')
        else:
            print("No price changes in the last 7 days")

        return df

    def generate_user_behavior_analytics(self):
        """User behavior analytics"""
        print("\n👥 USER BEHAVIOR ANALYTICS")
        print("=" * 60)

        # Search patterns
        search_query = """
        SELECT 
            product_name,
            COUNT(DISTINCT session_id) as unique_searchers,
            SUM(search_count) as total_searches,
            AVG(search_count) as avg_searches_per_user,
            MAX(updated_at) as last_searched
        FROM user_searches
        WHERE created_at > NOW() - INTERVAL '7 days'
        GROUP BY product_name
        ORDER BY total_searches DESC
        LIMIT 20
        """

        search_df = pd.read_sql_query(search_query, self.conn)

        print("\nTop Searched Products (Last 7 Days):")
        print(search_df.to_string(index=False))

        # Shopping list stats
        shopping_query = """
        SELECT 
            category,
            COUNT(*) as items_added,
            COUNT(*) FILTER (WHERE purchased = TRUE) as items_purchased,
            COUNT(*) FILTER (WHERE purchased = FALSE) as items_pending,
            AVG(price) as avg_item_price,
            SUM(price) FILTER (WHERE purchased = TRUE) as total_purchased_value
        FROM shopping_list sl
        JOIN products p ON sl.product_id = p.id
        WHERE sl.created_at > NOW() - INTERVAL '7 days'
        GROUP BY category
        ORDER BY items_added DESC
        """

        shopping_df = pd.read_sql_query(shopping_query, self.conn)

        if len(shopping_df) > 0:
            shopping_df['avg_item_price'] = shopping_df['avg_item_price'].round(2)
            shopping_df['total_purchased_value'] = shopping_df['total_purchased_value'].round(2)

            print("\nShopping List Activity by Category:")
            print(shopping_df.to_string(index=False))

            # Upload both to lake
            self.upload_to_lake(search_df, 'search_analytics.parquet')
            self.upload_to_lake(shopping_df, 'shopping_analytics.parquet')

        return search_df, shopping_df

    def generate_comparative_analytics(self):
        """Cross-store price comparison"""
        print("\n⚖️  COMPARATIVE ANALYTICS")
        print("=" * 60)

        query = """
        WITH price_comparison AS (
            SELECT 
                product_name,
                category,
                MIN(price) as best_price,
                MAX(price) as worst_price,
                AVG(price) as avg_price,
                MAX(price) - MIN(price) as price_spread,
                COUNT(DISTINCT store) as num_stores,
                STRING_AGG(DISTINCT store, ', ' ORDER BY store) as stores
            FROM products
            GROUP BY product_name, category
            HAVING COUNT(DISTINCT store) > 1
        )
        SELECT 
            product_name,
            category,
            best_price,
            worst_price,
            avg_price,
            price_spread,
            (price_spread / best_price * 100) as spread_percentage,
            num_stores,
            stores
        FROM price_comparison
        ORDER BY price_spread DESC
        LIMIT 20
        """

        df = pd.read_sql_query(query, self.conn)

        price_cols = ['best_price', 'worst_price', 'avg_price', 'price_spread']
        for col in price_cols:
            df[col] = df[col].round(2)
        df['spread_percentage'] = df['spread_percentage'].round(2)

        print("\nBiggest Price Differences Across Stores:")
        print(df[['product_name', 'best_price', 'worst_price', 'price_spread',
                  'spread_percentage', 'num_stores']].to_string(index=False))

        # Upload to lake
        self.upload_to_lake(df, 'comparative_analytics.parquet')

        return df

    def generate_dataset_quality_metrics(self):
        """Data quality metrics"""
        print("\n✅ DATA QUALITY METRICS")
        print("=" * 60)

        # Overall stats
        cursor = self.conn.cursor()

        cursor.execute("SELECT COUNT(*) FROM products")
        total_products = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(DISTINCT product_name) FROM products")
        unique_products = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(DISTINCT store) FROM products")
        unique_stores = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(*) FROM products WHERE price IS NULL")
        null_prices = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(*) FROM products WHERE product_name IS NULL OR product_name = ''")
        null_names = cursor.fetchone()[0]

        cursor.execute("SELECT AVG(price), STDDEV(price) FROM products WHERE price IS NOT NULL")
        avg_price, stddev_price = cursor.fetchone()

        print(f"\nDataset Overview:")
        print(f"  Total Products: {total_products}")
        print(f"  Unique Products: {unique_products}")
        print(f"  Unique Stores: {unique_stores}")
        print(f"  Duplicate Rate: {((total_products - unique_products) / total_products * 100):.2f}%")
        print(f"\nData Quality:")
        print(f"  Null Prices: {null_prices} ({null_prices / total_products * 100:.2f}%)")
        print(f"  Null Names: {null_names} ({null_names / total_products * 100:.2f}%)")
        print(f"  Quality Score: {((total_products - null_prices - null_names) / total_products * 100):.2f}%")
        print(f"\nPrice Statistics:")
        print(f"  Average Price: ${avg_price:.2f}")
        print(f"  Price Std Dev: ${stddev_price:.2f}")

        cursor.close()

    def cleanup_old_data(self):
        """Clean up old data"""
        print("\n🧹 DATA CLEANUP")
        print("=" * 60)

        cursor = self.conn.cursor()

        # Delete old searches
        cursor.execute("""
            DELETE FROM user_searches
            WHERE created_at < NOW() - INTERVAL '30 days'
        """)
        deleted_searches = cursor.rowcount

        # Delete old price history
        cursor.execute("""
            DELETE FROM price_history
            WHERE changed_at < NOW() - INTERVAL '90 days'
        """)
        deleted_history = cursor.rowcount

        # Delete old purchased items
        cursor.execute("""
            DELETE FROM shopping_list
            WHERE purchased = TRUE AND updated_at < NOW() - INTERVAL '30 days'
        """)
        deleted_lists = cursor.rowcount

        self.conn.commit()
        cursor.close()

        print(f"  Deleted {deleted_searches} old search records (>30 days)")
        print(f"  Deleted {deleted_history} old price history records (>90 days)")
        print(f"  Deleted {deleted_lists} old shopping list items (>30 days)")

    def run(self):
        """Main processing loop"""
        print("🚀 Starting Enhanced Batch Processor...")
        print(f"   Interval: {BATCH_INTERVAL} seconds")
        print("")

        while True:
            try:
                print("\n" + "=" * 60)
                print(f"BATCH PROCESSING - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
                print("=" * 60)

                # Run all analytics
                self.generate_product_analytics()
                self.generate_category_analytics()
                self.generate_store_analytics()
                self.generate_price_trends()
                self.generate_user_behavior_analytics()
                self.generate_comparative_analytics()
                self.generate_dataset_quality_metrics()
                self.cleanup_old_data()

                print("\n" + "=" * 60)
                print(f"✅ Batch processing complete!")
                print(f"   Next run in {BATCH_INTERVAL} seconds")
                print("=" * 60)

                time.sleep(BATCH_INTERVAL)

            except KeyboardInterrupt:
                print("\nShutting down batch processor...")
                break
            except Exception as e:
                print(f"❌ Error in batch processing: {e}")
                time.sleep(60)


def main():
    processor = EnhancedBatchProcessor()
    processor.run()


if __name__ == "__main__":
    main()