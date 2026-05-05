import os
import json
import csv
import time
import random
import requests
import psycopg2
import pandas as pd
from datetime import datetime
from kafka import KafkaProducer
from minio import Minio

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
POSTGRES_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'postgres'),
    'port': os.getenv('POSTGRES_PORT', '5432'),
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
METADATA_SERVICE_URL = 'http://metadata-service:8001'


class IngestionOrchestrator:

    def __init__(self):
        self.kafka_producer = None
        self.minio_client = None
        self.db_conn = None
        self._initialize_connections()

    def _initialize_connections(self):
        time.sleep(15)

        # Kafka
        self.kafka_producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("✓ Kafka producer initialized")

        # MinIO
        self.minio_client = Minio(
            MINIO_CONFIG['endpoint'],
            access_key=MINIO_CONFIG['access_key'],
            secret_key=MINIO_CONFIG['secret_key'],
            secure=MINIO_CONFIG['secure']
        )
        print("✓ MinIO client initialized")

        # PostgreSQL
        self.db_conn = psycopg2.connect(**POSTGRES_CONFIG)
        print("✓ Database connected")

    def register_dataset_metadata(self, dataset_name, schema, source, source_type, lake_path, row_count, description):
        try:
            metadata = {
                'dataset_name': dataset_name,
                'schema_json': schema,
                'version': '1.0',
                'source': source,
                'source_type': source_type,
                'lake_path': lake_path,
                'row_count': row_count,
                'description': description,
                'tags': [source_type, 'product-data']
            }

            response = requests.post(
                f"{METADATA_SERVICE_URL}/metadata",
                json=metadata,
                timeout=10
            )

            if response.status_code == 200:
                print(f"✓ Registered metadata for {dataset_name}")
                return True
            else:
                print(f"⚠️ Failed to register metadata: {response.text}")
                return False

        except Exception as e:
            print(f"❌ Error registering metadata: {e}")
            return False

    def ingest_csv_to_lake(self, csv_path, dataset_name, source_name):
        try:
            print(f"\n📥 Ingesting {dataset_name} from {csv_path}...")

            df = pd.read_csv(csv_path)
            print(f"  Read {len(df)} rows")

            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            raw_object = f"{timestamp}/{dataset_name}.csv"

            self.minio_client.fput_object(
                'raw',
                raw_object,
                csv_path,
                metadata={
                    'source': source_name,
                    'dataset': dataset_name,
                    'ingested_at': datetime.now().isoformat()
                }
            )
            lake_path = f"s3://raw/{raw_object}"
            print(f"  ✓ Uploaded to data lake: {lake_path}")

            schema = {col: str(df[col].dtype) for col in df.columns}
            self.register_dataset_metadata(
                dataset_name=dataset_name,
                schema=schema,
                source=source_name,
                source_type='csv',
                lake_path=lake_path,
                row_count=len(df),
                description=f"Product data from {source_name}"
            )

            cursor = self.db_conn.cursor()
            for _, row in df.iterrows():
                cursor.execute("""
                    INSERT INTO products (product_name, store, price, category, source_dataset)
                    VALUES (%s, %s, %s, %s, %s)
                """, (
                    row['product_name'],
                    row['store'],
                    float(row['price']),
                    row['category'],
                    dataset_name
                ))

            self.db_conn.commit()
            cursor.close()
            print(f"  ✓ Loaded into database")

            event = {
                'event_type': 'dataset_ingested',
                'dataset_name': dataset_name,
                'source': source_name,
                'row_count': len(df),
                'lake_path': lake_path,
                'timestamp': datetime.now().isoformat()
            }
            self.kafka_producer.send('ingestion-events', value=event)
            print(f"  ✓ Published ingestion event")

            return True

        except Exception as e:
            print(f"❌ Error ingesting CSV: {e}")
            return False

    def ingest_json_to_lake(self, json_path, dataset_name, source_name):
        try:
            print(f"\n📥 Ingesting {dataset_name} from {json_path}...")

            # 1. Read JSON
            with open(json_path, 'r') as f:
                data = json.load(f)

            if isinstance(data, dict) and 'products' in data:
                products = data['products']
            elif isinstance(data, list):
                products = data
            else:
                raise ValueError("Invalid JSON format")

            df = pd.DataFrame(products)
            print(f"  Read {len(df)} rows")

            # 2. Upload RAW to MinIO
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            raw_object = f"{timestamp}/{dataset_name}.json"

            self.minio_client.fput_object(
                'raw',
                raw_object,
                json_path,
                metadata={
                    'source': source_name,
                    'dataset': dataset_name,
                    'ingested_at': datetime.now().isoformat()
                }
            )
            lake_path = f"s3://raw/{raw_object}"
            print(f"  ✓ Uploaded to data lake: {lake_path}")

            # 3. Register metadata
            schema = {col: str(df[col].dtype) for col in df.columns}
            self.register_dataset_metadata(
                dataset_name=dataset_name,
                schema=schema,
                source=source_name,
                source_type='json',
                lake_path=lake_path,
                row_count=len(df),
                description=f"Product data from {source_name}"
            )

            # 4. Load into database
            cursor = self.db_conn.cursor()
            for _, row in df.iterrows():
                cursor.execute("""
                    INSERT INTO products (product_name, store, price, category, source_dataset)
                    VALUES (%s, %s, %s, %s, %s)
                """, (
                    row['product_name'],
                    row['store'],
                    float(row['price']),
                    row.get('category', 'Unknown'),
                    dataset_name
                ))

            self.db_conn.commit()
            cursor.close()
            print(f"  ✓ Loaded into database")

            # 5. Send Kafka event
            event = {
                'event_type': 'dataset_ingested',
                'dataset_name': dataset_name,
                'source': source_name,
                'row_count': len(df),
                'lake_path': lake_path,
                'timestamp': datetime.now().isoformat()
            }
            self.kafka_producer.send('ingestion-events', value=event)
            print(f"  ✓ Published ingestion event")

            return True

        except Exception as e:
            print(f"❌ Error ingesting JSON: {e}")
            return False

    def simulate_price_changes(self):
        """Simulate real-time price changes (existing functionality)"""
        try:
            cursor = self.db_conn.cursor()

            while True:
                # Get random products
                cursor.execute("""
                    SELECT id, product_name, store, price, category, source_dataset
                    FROM products
                    ORDER BY RANDOM()
                    LIMIT 5
                """)
                products = cursor.fetchall()

                for product in products:
                    product_id, product_name, store, old_price, category, source_dataset = product

                    # Simulate price change
                    price_change = random.uniform(-0.10, 0.10)
                    new_price = round(float(old_price) * (1 + price_change), 2)

                    # Create event
                    event = {
                        'event_type': 'price_change',
                        'product_id': product_id,
                        'product_name': product_name,
                        'store': store,
                        'category': category,
                        'source_dataset': source_dataset,
                        'old_price': float(old_price),
                        'new_price': new_price,
                        'timestamp': datetime.now().isoformat()
                    }

                    # Send to Kafka
                    self.kafka_producer.send('product-events', value=event)

                    # Update database
                    cursor.execute(
                        "UPDATE products SET price = %s WHERE id = %s",
                        (new_price, product_id)
                    )

                    # Record in price history
                    cursor.execute("""
                        INSERT INTO price_history (product_id, old_price, new_price)
                        VALUES (%s, %s, %s)
                    """, (product_id, float(old_price), new_price))

                self.db_conn.commit()
                time.sleep(30)  # Every 30 seconds

        except KeyboardInterrupt:
            print("\nStopping price simulation...")
        except Exception as e:
            print(f"Error in price simulation: {e}")

    def run(self):
        print("🚀 Starting Ingestion Orchestrator...")

        # Initial ingestion
        print("\n" + "=" * 60)
        print("INITIAL DATA INGESTION")
        print("=" * 60)

        # Source 1: Main products CSV
        if os.path.exists('/app/data/products.csv'):
            self.ingest_csv_to_lake(
                '/app/data/products.csv',
                'main_products',
                'primary_store_feed'
            )

        # Source 2: Competitor prices JSON
        if os.path.exists('/app/data/competitor_prices.json'):
            self.ingest_json_to_lake(
                '/app/data/competitor_prices.json',
                'competitor_products',
                'competitor_api'
            )

        print("\n" + "=" * 60)
        print("STARTING REAL-TIME PRICE MONITORING")
        print("=" * 60)

        # Start price simulation
        self.simulate_price_changes()


def main():
    orchestrator = IngestionOrchestrator()
    orchestrator.run()


if __name__ == "__main__":
    main()