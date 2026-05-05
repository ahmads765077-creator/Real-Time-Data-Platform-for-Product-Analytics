import os
import json
import time
import random
import csv
import psycopg2
from kafka import KafkaProducer
from datetime import datetime

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
POSTGRES_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'postgres'),
    'port': os.getenv('POSTGRES_PORT', '5433'),
    'user': os.getenv('POSTGRES_USER', 'dataplatform'),
    'password': os.getenv('POSTGRES_PASSWORD', 'dataplatform123'),
    'database': os.getenv('POSTGRES_DB', 'products_db')
}


def wait_for_kafka():
    max_retries = 30
    retry_count = 0

    while retry_count < max_retries:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            producer.close()
            print("✓ Kafka is ready!")
            return True
        except Exception as e:
            retry_count += 1
            print(f"Waiting for Kafka... ({retry_count}/{max_retries})")
            time.sleep(2)

    return False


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


def load_initial_data():
    try:
        conn = psycopg2.connect(**POSTGRES_CONFIG)
        cursor = conn.cursor()

        cursor.execute("SELECT COUNT(*) FROM products")
        count = cursor.fetchone()[0]

        if count > 0:
            print(f"✓ Database already contains {count} products. Skipping initial load.")
            cursor.close()
            conn.close()
            return

        # Load data from CSV
        csv_path = '/app/data/products.csv'
        with open(csv_path, 'r') as file:
            csv_reader = csv.DictReader(file)
            products_loaded = 0

            for row in csv_reader:
                cursor.execute(
                    """
                    INSERT INTO products (product_name, store, price, category)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (row['product_name'], row['store'], float(row['price']), row['category'])
                )
                products_loaded += 1

            conn.commit()
            print(f"✓ Loaded {products_loaded} products into database")

        cursor.close()
        conn.close()
    except Exception as e:
        print(f"Error loading initial data: {e}")


def simulate_price_changes(producer):
    try:
        conn = psycopg2.connect(**POSTGRES_CONFIG)
        cursor = conn.cursor()

        while True:
            cursor.execute(
                """
                SELECT id, product_name, store, price, category
                FROM products
                ORDER BY RANDOM()
                LIMIT 5
                """
            )
            products = cursor.fetchall()

            for product in products:
                product_id, product_name, store, old_price, category = product

                #    price change (±10%
                price_change = random.uniform(-0.10, 0.10)
                new_price = round(float(old_price) * (1 + price_change), 2)

                event = {
                    'event_type': 'price_change',
                    'product_id': product_id,
                    'product_name': product_name,
                    'store': store,
                    'category': category,
                    'old_price': float(old_price),
                    'new_price': new_price,
                    'timestamp': datetime.now().isoformat()
                }

                producer.send('product-events', value=event)
                print(f"📤 Price change event: {product_name} at {store}: ${old_price} → ${new_price}")

                cursor.execute(
                    "UPDATE products SET price = %s WHERE id = %s",
                    (new_price, product_id)
                )

                # Record in price history
                cursor.execute(
                    """
                    INSERT INTO price_history (product_id, old_price, new_price)
                    VALUES (%s, %s, %s)
                    """,
                    (product_id, float(old_price), new_price)
                )

            conn.commit()

            time.sleep(30)

    except KeyboardInterrupt:
        print("\nShutting down producer...")
    except Exception as e:
        print(f"Error in price simulation: {e}")
    finally:
        cursor.close()
        conn.close()


def main():
    print("🚀 Starting Kafka Producer Service...")

    # Wait for services
    if not wait_for_kafka():
        print("❌ Failed to connect to Kafka")
        return

    if not wait_for_postgres():
        print("❌ Failed to connect to PostgreSQL")
        return

    # Load initial data
    load_initial_data()

    # Create Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=3
    )

    print("✓ Kafka Producer initialized")
    print("📊 Starting price change simulation...")

    # Start simulating price changes
    simulate_price_changes(producer)


if __name__ == "__main__":
    main()