import os
import json
import uuid
import psycopg2
import redis
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List, Optional
from datetime import datetime
from kafka import KafkaProducer


POSTGRES_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'postgres'),
    'port': os.getenv('POSTGRES_PORT', '5433'),
    'user': os.getenv('POSTGRES_USER', 'dataplatform'),
    'password': os.getenv('POSTGRES_PASSWORD', 'dataplatform123'),
    'database': os.getenv('POSTGRES_DB', 'products_db')
}
REDIS_HOST = os.getenv('REDIS_HOST', 'redis')
REDIS_PORT = int(os.getenv('REDIS_PORT', '6379'))
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')


app = FastAPI(title="Data Platform API", version="1.0.0")


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def get_db_connection():
    return psycopg2.connect(**POSTGRES_CONFIG)


redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

# Kafka producer
kafka_producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)


# Pydantic models
class Product(BaseModel):
    id: int
    product_name: str
    store: str
    price: float
    category: Optional[str]


class SearchRequest(BaseModel):
    query: str
    session_id: str


class WatchlistItem(BaseModel):
    session_id: str
    product_id: int


class ShoppingListItem(BaseModel):
    session_id: str
    product_id: int
    product_name: str
    store: str
    price: float


class PurchaseUpdate(BaseModel):
    session_id: str
    item_id: int
    purchased: bool


# API Endpoints

@app.get("/")
async def root():
    return {
        "message": "Data Platform API",
        "version": "1.0.0",
        "endpoints": [
            "/search",
            "/recommendations",
            "/watchlist",
            "/shopping-list",
            "/notifications",
            "/health"
        ]
    }


@app.get("/health")
async def health_check():
    try:
        conn = get_db_connection()
        conn.close()
        redis_client.ping()
        return {"status": "healthy", "timestamp": datetime.now().isoformat()}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Service unhealthy: {str(e)}")


@app.post("/search")
async def search_products(request: SearchRequest):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        # Search products
        cursor.execute(
            """
            SELECT id, product_name, store, price, category
            FROM products
            WHERE LOWER(product_name) LIKE LOWER(%s)
            ORDER BY price ASC
            """,
            (f"%{request.query}%",)
        )

        results = []
        for row in cursor.fetchall():
            results.append({
                "id": row[0],
                "product_name": row[1],
                "store": row[2],
                "price": float(row[3]),
                "category": row[4]
            })

        # Record search in database
        cursor.execute(
            """
            INSERT INTO user_searches (session_id, product_name)
            VALUES (%s, %s)
            ON CONFLICT (session_id, product_name)
            DO UPDATE SET search_count = user_searches.search_count + 1, updated_at = CURRENT_TIMESTAMP
            """,
            (request.session_id, request.query)
        )

        conn.commit()
        cursor.close()
        conn.close()

        # Send search event to Kafka
        event = {
            'event_type': 'product_search',
            'session_id': request.session_id,
            'query': request.query,
            'result_count': len(results),
            'timestamp': datetime.now().isoformat()
        }
        kafka_producer.send('user-events', value=event)

        return {"results": results, "count": len(results)}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/recommendations/{session_id}")
async def get_recommendations(session_id: str):
    """Get product recommendations based on search history"""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        # Get user's search history
        cursor.execute(
            """
            SELECT DISTINCT ON (product_name) product_name, updated_at
            FROM user_searches
            WHERE session_id = %s
            ORDER BY product_name, updated_at DESC
            LIMIT 5
            """,
            (session_id,)
        )

        searched_products = [row[0] for row in cursor.fetchall()]

        if not searched_products:
            cursor.close()
            conn.close()
            return {"recommendations": []}

        # Get categories of searched products
        cursor.execute(
            """
            SELECT DISTINCT category
            FROM products
            WHERE product_name = ANY(%s)
            """,
            (searched_products,)
        )

        categories = [row[0] for row in cursor.fetchall() if row[0]]

        # Get recommendations from same categories
        cursor.execute(
            """
            SELECT DISTINCT ON (product_name) id, product_name, store, price, category
            FROM products
            WHERE category = ANY(%s)
            AND product_name NOT IN (
                SELECT product_name FROM user_searches WHERE session_id = %s
            )
            ORDER BY product_name, price ASC
            LIMIT 10
            """,
            (categories, session_id)
        )

        recommendations = []
        for row in cursor.fetchall():
            recommendations.append({
                "id": row[0],
                "product_name": row[1],
                "store": row[2],
                "price": float(row[3]),
                "category": row[4]
            })

        cursor.close()
        conn.close()

        return {"recommendations": recommendations}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/watchlist")
async def add_to_watchlist(item: WatchlistItem):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute(
            "SELECT price FROM products WHERE id = %s",
            (item.product_id,)
        )
        result = cursor.fetchone()

        if not result:
            raise HTTPException(status_code=404, detail="Product not found")

        price = float(result[0])

        cursor.execute(
            """
            INSERT INTO watchlist (session_id, product_id, marked_price, current_price)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (session_id, product_id) DO NOTHING
            """,
            (item.session_id, item.product_id, price, price)
        )

        conn.commit()
        cursor.close()
        conn.close()

        return {"message": "Product added to watchlist", "product_id": item.product_id}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/watchlist/{session_id}")
async def get_watchlist(session_id: str):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute(
            """
            SELECT w.id, w.product_id, p.product_name, p.store, 
                   w.marked_price, w.current_price, w.price_changed
            FROM watchlist w
            JOIN products p ON w.product_id = p.id
            WHERE w.session_id = %s
            ORDER BY w.created_at DESC
            """,
            (session_id,)
        )

        watchlist = []
        for row in cursor.fetchall():
            watchlist.append({
                "id": row[0],
                "product_id": row[1],
                "product_name": row[2],
                "store": row[3],
                "marked_price": float(row[4]),
                "current_price": float(row[5]),
                "price_changed": row[6]
            })

        cursor.close()
        conn.close()

        return {"watchlist": watchlist}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/shopping-list")
async def add_to_shopping_list(item: ShoppingListItem):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute(
            """
            INSERT INTO shopping_list (session_id, product_id, product_name, store, price)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (item.session_id, item.product_id, item.product_name, item.store, item.price)
        )

        conn.commit()
        cursor.close()
        conn.close()

        return {"message": "Product added to shopping list"}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/shopping-list/{session_id}")
async def get_shopping_list(session_id: str):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute(
            """
            SELECT id, product_id, product_name, store, price, purchased
            FROM shopping_list
            WHERE session_id = %s
            ORDER BY created_at DESC
            """,
            (session_id,)
        )

        shopping_list = []
        total_price = 0

        for row in cursor.fetchall():
            item = {
                "id": row[0],
                "product_id": row[1],
                "product_name": row[2],
                "store": row[3],
                "price": float(row[4]),
                "purchased": row[5]
            }
            shopping_list.append(item)
            if not item["purchased"]:
                total_price += item["price"]

        cursor.close()
        conn.close()

        return {
            "shopping_list": shopping_list,
            "total_price": round(total_price, 2)
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.put("/shopping-list/purchase")
async def update_purchase_status(update: PurchaseUpdate):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute(
            """
            UPDATE shopping_list
            SET purchased = %s
            WHERE id = %s AND session_id = %s
            """,
            (update.purchased, update.item_id, update.session_id)
        )

        conn.commit()
        cursor.close()
        conn.close()

        return {"message": "Purchase status updated"}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/notifications/{session_id}")
async def get_notifications(session_id: str):
    try:
        notifications = []
        notification_keys = redis_client.lrange(f"notifications:{session_id}", 0, -1)

        for notif_json in notification_keys:
            notifications.append(json.loads(notif_json))

        redis_client.delete(f"notifications:{session_id}")

        return {"notifications": notifications}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.delete("/watchlist/{session_id}/{watchlist_id}")
async def remove_from_watchlist(session_id: str, watchlist_id: int):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute(
            "DELETE FROM watchlist WHERE id = %s AND session_id = %s",
            (watchlist_id, session_id)
        )

        conn.commit()
        cursor.close()
        conn.close()

        return {"message": "Item removed from watchlist"}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.delete("/shopping-list/{session_id}/{item_id}")
async def remove_from_shopping_list(session_id: str, item_id: int):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute(
            "DELETE FROM shopping_list WHERE id = %s AND session_id = %s",
            (item_id, session_id)
        )

        conn.commit()
        cursor.close()
        conn.close()

        return {"message": "Item removed from shopping list"}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)