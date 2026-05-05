import os
import json
from datetime import datetime
from typing import List, Optional
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from fastapi.middleware.cors import CORSMiddleware

POSTGRES_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'postgres'),
    'port': os.getenv('POSTGRES_PORT', '5432'),
    'user': os.getenv('POSTGRES_USER', 'dataplatform'),
    'password': os.getenv('POSTGRES_PASSWORD', 'dataplatform123'),
    'database': os.getenv('POSTGRES_DB', 'products_db')
}

app = FastAPI(title="Metadata Catalog Service", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Pydantic models
class DatasetMetadata(BaseModel):
    dataset_name: str
    schema_json: dict
    version: str
    source: str
    source_type: Optional[str] = None
    lake_path: Optional[str] = None
    row_count: Optional[int] = 0
    size_bytes: Optional[int] = 0
    description: Optional[str] = None
    tags: Optional[List[str]] = None


class DatasetUpdate(BaseModel):
    schema_json: Optional[dict] = None
    version: Optional[str] = None
    row_count: Optional[int] = None
    size_bytes: Optional[int] = None
    lake_path: Optional[str] = None
    description: Optional[str] = None
    tags: Optional[List[str]] = None


class LineageRecord(BaseModel):
    dataset_name: str
    parent_dataset: Optional[str] = None
    transformation_type: Optional[str] = None
    processing_job: Optional[str] = None


class QualityMetric(BaseModel):
    dataset_name: str
    metric_name: str
    metric_value: Optional[float] = None
    check_passed: bool
    details: Optional[dict] = None


def get_db_connection():
    return psycopg2.connect(**POSTGRES_CONFIG)



# METADATA ENDPOINTS
@app.get("/")
async def root():
    return {
        "service": "Metadata Catalog Service",
        "version": "1.0.0",
        "endpoints": [
            "/metadata",
            "/metadata/{dataset_name}",
            "/lineage/{dataset_name}",
            "/quality/{dataset_name}",
            "/health"
        ]
    }


@app.get("/health")
async def health_check():
    try:
        conn = get_db_connection()
        conn.close()
        return {"status": "healthy", "timestamp": datetime.now().isoformat()}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Unhealthy: {str(e)}")


@app.get("/metadata")
async def list_datasets():
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)

        cursor.execute("""
            SELECT 
                dataset_name,
                version,
                source,
                source_type,
                row_count,
                size_bytes,
                last_updated,
                description,
                tags
            FROM dataset_metadata
            ORDER BY last_updated DESC
        """)

        datasets = cursor.fetchall()

        cursor.close()
        conn.close()

        return {
            "datasets": datasets,
            "total_count": len(datasets)
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/metadata/{dataset_name}")
async def get_dataset_metadata(dataset_name: str):
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)

        cursor.execute("""
            SELECT *
            FROM dataset_metadata
            WHERE dataset_name = %s
        """, (dataset_name,))

        dataset = cursor.fetchone()

        if not dataset:
            cursor.close()
            conn.close()
            raise HTTPException(status_code=404, detail="Dataset not found")

        cursor.close()
        conn.close()

        return dataset

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/metadata")
async def register_dataset(metadata: DatasetMetadata):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute("""
            INSERT INTO dataset_metadata (
                dataset_name, schema_json, version, source, source_type,
                lake_path, row_count, size_bytes, description, tags
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (dataset_name)
            DO UPDATE SET
                schema_json = EXCLUDED.schema_json,
                version = EXCLUDED.version,
                source = EXCLUDED.source,
                source_type = EXCLUDED.source_type,
                lake_path = EXCLUDED.lake_path,
                row_count = EXCLUDED.row_count,
                size_bytes = EXCLUDED.size_bytes,
                description = EXCLUDED.description,
                tags = EXCLUDED.tags,
                last_updated = CURRENT_TIMESTAMP
            RETURNING id
        """, (
            metadata.dataset_name,
            json.dumps(metadata.schema_json),
            metadata.version,
            metadata.source,
            metadata.source_type,
            metadata.lake_path,
            metadata.row_count,
            metadata.size_bytes,
            metadata.description,
            metadata.tags
        ))

        dataset_id = cursor.fetchone()[0]
        conn.commit()

        cursor.close()
        conn.close()

        return {
            "message": "Dataset registered successfully",
            "dataset_id": dataset_id,
            "dataset_name": metadata.dataset_name
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.put("/metadata/{dataset_name}")
async def update_dataset_metadata(dataset_name: str, update: DatasetUpdate):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        update_fields = []
        values = []

        if update.schema_json is not None:
            update_fields.append("schema_json = %s")
            values.append(json.dumps(update.schema_json))

        if update.version is not None:
            update_fields.append("version = %s")
            values.append(update.version)

        if update.row_count is not None:
            update_fields.append("row_count = %s")
            values.append(update.row_count)

        if update.size_bytes is not None:
            update_fields.append("size_bytes = %s")
            values.append(update.size_bytes)

        if update.lake_path is not None:
            update_fields.append("lake_path = %s")
            values.append(update.lake_path)

        if update.description is not None:
            update_fields.append("description = %s")
            values.append(update.description)

        if update.tags is not None:
            update_fields.append("tags = %s")
            values.append(update.tags)

        if not update_fields:
            raise HTTPException(status_code=400, detail="No fields to update")

        update_fields.append("last_updated = CURRENT_TIMESTAMP")
        values.append(dataset_name)

        query = f"""
            UPDATE dataset_metadata
            SET {', '.join(update_fields)}
            WHERE dataset_name = %s
        """

        cursor.execute(query, values)

        if cursor.rowcount == 0:
            cursor.close()
            conn.close()
            raise HTTPException(status_code=404, detail="Dataset not found")

        conn.commit()
        cursor.close()
        conn.close()

        return {"message": "Dataset updated successfully"}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.delete("/metadata/{dataset_name}")
async def delete_dataset(dataset_name: str):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute("""
            DELETE FROM dataset_metadata
            WHERE dataset_name = %s
        """, (dataset_name,))

        if cursor.rowcount == 0:
            cursor.close()
            conn.close()
            raise HTTPException(status_code=404, detail="Dataset not found")

        conn.commit()
        cursor.close()
        conn.close()

        return {"message": "Dataset deleted successfully"}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))



# LINEAGE ENDPOINTS

@app.get("/lineage/{dataset_name}")
async def get_dataset_lineage(dataset_name: str):
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)

        cursor.execute("""
            SELECT *
            FROM data_lineage
            WHERE dataset_name = %s OR parent_dataset = %s
            ORDER BY created_at DESC
        """, (dataset_name, dataset_name))

        lineage = cursor.fetchall()

        cursor.close()
        conn.close()

        return {"lineage": lineage}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/lineage")
async def record_lineage(lineage: LineageRecord):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute("""
            INSERT INTO data_lineage (
                dataset_name, parent_dataset, transformation_type, processing_job
            ) VALUES (%s, %s, %s, %s)
            RETURNING id
        """, (
            lineage.dataset_name,
            lineage.parent_dataset,
            lineage.transformation_type,
            lineage.processing_job
        ))

        lineage_id = cursor.fetchone()[0]
        conn.commit()

        cursor.close()
        conn.close()

        return {
            "message": "Lineage recorded successfully",
            "lineage_id": lineage_id
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# DATA QUALITY ENDPOINTS
@app.get("/quality/{dataset_name}")
async def get_quality_metrics(dataset_name: str):
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)

        cursor.execute("""
            SELECT *
            FROM data_quality
            WHERE dataset_name = %s
            ORDER BY checked_at DESC
            LIMIT 100
        """, (dataset_name,))

        metrics = cursor.fetchall()

        cursor.close()
        conn.close()

        return {"metrics": metrics}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/quality")
async def record_quality_metric(metric: QualityMetric):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        cursor.execute("""
            INSERT INTO data_quality (
                dataset_name, metric_name, metric_value, check_passed, details
            ) VALUES (%s, %s, %s, %s, %s)
            RETURNING id
        """, (
            metric.dataset_name,
            metric.metric_name,
            metric.metric_value,
            metric.check_passed,
            json.dumps(metric.details) if metric.details else None
        ))

        metric_id = cursor.fetchone()[0]
        conn.commit()

        cursor.close()
        conn.close()

        return {
            "message": "Quality metric recorded successfully",
            "metric_id": metric_id
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/stats")
async def get_platform_stats():
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)

        cursor.execute("""
            SELECT
                COUNT(*) as total_datasets,
                SUM(row_count) as total_rows,
                SUM(size_bytes) as total_size_bytes,
                COUNT(DISTINCT source) as unique_sources
            FROM dataset_metadata
        """)

        stats = cursor.fetchone()

        cursor.close()
        conn.close()

        return stats

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8001)