import os
import json
import time
import redis
import psycopg2
from kafka import KafkaConsumer
from datetime import datetime
from minio import Minio
import io

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
REDIS_HOST = os.getenv('REDIS_HOST', 'redis')
REDIS_PORT = int(os.getenv('REDIS_PORT', '6379'))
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


def wait_for_services():
    max_retries = 30

    retry_count = 0
    while retry_count < max_retries:
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='latest',
                enable_auto_commit=True
            )
            consumer.close()
            print("✓ Kafka is ready!")
            break
        except Exception as e:
            retry_count += 1
            print(f"Waiting for Kafka... ({retry_count}/{max_retries})")
            time.sleep(2)

    # Wait for Redis
    retry_count = 0
    while retry_count < max_retries:
        try:
            r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
            r.ping()
            print("✓ Redis is ready!")
            break
        except Exception as e:
            retry_count += 1
            print(f"Waiting for Redis... ({retry_count}/{max_retries})")
            time.sleep(2)

    # Wait for PostgreSQL
    retry_count = 0
    while retry_count < max_retries:
        try:
            conn = psycopg2.connect(**POSTGRES_CONFIG)
            conn.close()
            print("✓ PostgreSQL is ready!")
            break
        except Exception as e:
            retry_count += 1
            print(f"Waiting for PostgreSQL... ({retry_count}/{max_retries})")
            time.sleep(2)

    # Wait for MinIO
    retry_count = 0
    while retry_count < max_retries:
        try:
            minio_client = Minio(
                MINIO_CONFIG['endpoint'],
                access_key=MINIO_CONFIG['access_key'],
                secret_key=MINIO_CONFIG['secret_key'],
                secure=MINIO_CONFIG['secure']
            )
            minio_client.list_buckets()
            print("✓ MinIO is ready!")
            break
        except Exception as e:
            retry_count += 1
            print(f"Waiting for MinIO... ({retry_count}/{max_retries})")
            time.sleep(2)


def archive_event_to_lake(event, minio_client):
    try:
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
        event_type = event.get('event_type', 'unknown')
        object_name = f"{event_type}/{timestamp}.json"

        event_json = json.dumps(event, indent=2)
        buffer = io.BytesIO(event_json.encode('utf-8'))

        minio_client.put_object(
            'events',
            object_name,
            buffer,
            length=buffer.getbuffer().nbytes,
            content_type='application/json',
            metadata={'event_type': event_type, 'archived_at': datetime.now().isoformat()}
        )

    except Exception as e:
        print(f"⚠️ Failed to archive event: {e}")


def process_price_change_event(event, redis_client, db_conn, minio_client):
    try:
        product_id = event['product_id']
        product_name = event['product_name']
        store = event['store']
        old_price = event['old_price']
        new_price = event['new_price']

        # Cache the latest price in Redis
        cache_key = f"product:{product_id}:price"
        redis_client.set(cache_key, new_price, ex=3600)  # Expire in 1 hour

        # Cache product info
        product_info = {
            'product_name': product_name,
            'store': store,
            'price': new_price
        }
        redis_client.set(f"product:{product_id}:info", json.dumps(product_info), ex=3600)

        # Check watchlists and update if price changed
        cursor = db_conn.cursor()
        cursor.execute(
            """
            SELECT id, session_id, marked_price
            FROM watchlist
            WHERE product_id = %s
            """,
            (product_id,)
        )

        watchlist_items = cursor.fetchall()
        for item in watchlist_items:
            watchlist_id, session_id, marked_price = item

            # Check if price changed from marked price
            if abs(float(marked_price) - new_price) > 0.01:
                cursor.execute(
                    """
                    UPDATE watchlist
                    SET current_price = %s, price_changed = TRUE
                    WHERE id = %s
                    """,
                    (new_price, watchlist_id)
                )

                # Cache price change notification
                notification = {
                    'product_name': product_name,
                    'store': store,
                    'marked_price': float(marked_price),
                    'new_price': new_price,
                    'timestamp': datetime.now().isoformat()
                }
                redis_client.rpush(
                    f"notifications:{session_id}",
                    json.dumps(notification)
                )
                redis_client.expire(f"notifications:{session_id}", 86400)  # 24 hours

                print(f"📢 Price change notification for session {session_id}: {product_name} at {store}")

        db_conn.commit()
        cursor.close()

        # Archive event to data lake
        archive_event_to_lake(event, minio_client)

        print(f"✓ Processed price change: {product_name} at {store}: ${old_price} → ${new_price}")

    except Exception as e:
        print(f"Error processing price change event: {e}")
        db_conn.rollback()


def main():
    print("🚀 Starting Stream Processor Service...")

    # Wait for services
    wait_for_services()

    # Initialize connections
    redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    db_conn = psycopg2.connect(**POSTGRES_CONFIG)
    minio_client = Minio(
        MINIO_CONFIG['endpoint'],
        access_key=MINIO_CONFIG['access_key'],
        secret_key=MINIO_CONFIG['secret_key'],
        secure=MINIO_CONFIG['secure']
    )

    # Create Kafka consumer
    consumer = KafkaConsumer(
        'product-events',
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='latest',
        enable_auto_commit=True,
        group_id='stream-processor-group',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )

    print("✓ Stream Processor initialized")
    print("📊 Listening for events on 'product-events' topic...")

    try:
        for message in consumer:
            event = message.value

            if event.get('event_type') == 'price_change':
                process_price_change_event(event, redis_client, db_conn, minio_client)

    except KeyboardInterrupt:
        print("\nShutting down stream processor...")
    except Exception as e:
        print(f"Error in stream processor: {e}")
    finally:
        consumer.close()
        db_conn.close()
        redis_client.close()


if __name__ == "__main__":
    main()