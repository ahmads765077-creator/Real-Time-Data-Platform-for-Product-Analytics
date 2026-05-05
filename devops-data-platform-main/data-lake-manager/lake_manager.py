import os
import json
import io
from datetime import datetime
from minio import Minio
from minio.error import S3Error
import pandas as pd


class DataLakeManager:

    def __init__(self):
        self.endpoint = os.getenv('MINIO_ENDPOINT', 'minio:9000')
        self.access_key = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
        self.secret_key = os.getenv('MINIO_SECRET_KEY', 'minioadmin123')
        self.secure = os.getenv('MINIO_SECURE', 'false').lower() == 'true'

        self.client = Minio(
            self.endpoint,
            access_key=self.access_key,
            secret_key=self.secret_key,
            secure=self.secure
        )

        self.zones = {
            'raw': 'raw',
            'clean': 'clean',
            'curated': 'curated',
            'analytics': 'analytics',
            'events': 'events'
        }

        print("✓ Data Lake Manager initialized")
        self._verify_buckets()

    def _verify_buckets(self):
        """Verify all required buckets exist"""
        for zone, bucket in self.zones.items():
            if not self.client.bucket_exists(bucket):
                print(f"⚠️  Bucket '{bucket}' does not exist")
            else:
                print(f"✓ Bucket '{bucket}' ready")

    def upload_to_raw(self, file_path, object_name=None, metadata=None):
        """Upload file to raw zone"""
        return self._upload_file('raw', file_path, object_name, metadata)

    def upload_to_clean(self, file_path, object_name=None, metadata=None):
        """Upload file to clean zone"""
        return self._upload_file('clean', file_path, object_name, metadata)

    def upload_to_curated(self, file_path, object_name=None, metadata=None):
        """Upload file to curated zone"""
        return self._upload_file('curated', file_path, object_name, metadata)

    def upload_to_analytics(self, file_path, object_name=None, metadata=None):
        """Upload file to analytics zone"""
        return self._upload_file('analytics', file_path, object_name, metadata)

    def _upload_file(self, zone, file_path, object_name=None, metadata=None):
        """Generic file upload to any zone"""
        try:
            bucket = self.zones[zone]

            if object_name is None:
                object_name = os.path.basename(file_path)

            # Add timestamp prefix for versioning
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            object_path = f"{timestamp}/{object_name}"

            # Add metadata
            if metadata is None:
                metadata = {}
            metadata.update({
                'uploaded_at': datetime.now().isoformat(),
                'zone': zone,
                'original_filename': object_name
            })

            self.client.fput_object(
                bucket,
                object_path,
                file_path,
                metadata=metadata
            )

            print(f"✓ Uploaded {file_path} to {zone}/{object_path}")
            return f"s3://{bucket}/{object_path}"

        except S3Error as e:
            print(f"❌ MinIO error: {e}")
            return None

    def upload_dataframe_to_raw(self, df, object_name, format='parquet', metadata=None):
        """Upload pandas DataFrame to raw zone"""
        return self._upload_dataframe('raw', df, object_name, format, metadata)

    def upload_dataframe_to_clean(self, df, object_name, format='parquet', metadata=None):
        """Upload pandas DataFrame to clean zone"""
        return self._upload_dataframe('clean', df, object_name, format, metadata)

    def upload_dataframe_to_curated(self, df, object_name, format='parquet', metadata=None):
        """Upload pandas DataFrame to curated zone"""
        return self._upload_dataframe('curated', df, object_name, format, metadata)

    def _upload_dataframe(self, zone, df, object_name, format='parquet', metadata=None):
        """Upload DataFrame to MinIO"""
        try:
            bucket = self.zones[zone]

            # Add timestamp and format extension
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            if not object_name.endswith(f'.{format}'):
                object_name = f"{object_name}.{format}"
            object_path = f"{timestamp}/{object_name}"

            # Convert DataFrame to bytes
            buffer = io.BytesIO()
            if format == 'parquet':
                df.to_parquet(buffer, index=False)
            elif format == 'csv':
                df.to_csv(buffer, index=False)
            elif format == 'json':
                df.to_json(buffer, orient='records', lines=True)
            else:
                raise ValueError(f"Unsupported format: {format}")

            buffer.seek(0)

            # Add metadata
            if metadata is None:
                metadata = {}
            metadata.update({
                'uploaded_at': datetime.now().isoformat(),
                'zone': zone,
                'format': format,
                'rows': str(len(df)),
                'columns': str(len(df.columns))
            })

            self.client.put_object(
                bucket,
                object_path,
                buffer,
                length=buffer.getbuffer().nbytes,
                content_type=f'application/{format}',
                metadata=metadata
            )

            print(f"✓ Uploaded DataFrame ({len(df)} rows) to {zone}/{object_path}")
            return f"s3://{bucket}/{object_path}"

        except Exception as e:
            print(f"❌ Error uploading DataFrame: {e}")
            return None

    def download_from_lake(self, bucket, object_path, local_path):
        """Download file from data lake"""
        try:
            self.client.fget_object(bucket, object_path, local_path)
            print(f"✓ Downloaded {bucket}/{object_path} to {local_path}")
            return local_path
        except S3Error as e:
            print(f"❌ Error downloading: {e}")
            return None

    def read_dataframe_from_lake(self, bucket, object_path, format='parquet'):
        """Read DataFrame directly from data lake"""
        try:
            response = self.client.get_object(bucket, object_path)
            data = response.read()

            if format == 'parquet':
                df = pd.read_parquet(io.BytesIO(data))
            elif format == 'csv':
                df = pd.read_csv(io.BytesIO(data))
            elif format == 'json':
                df = pd.read_json(io.BytesIO(data), lines=True)
            else:
                raise ValueError(f"Unsupported format: {format}")

            print(f"✓ Read DataFrame ({len(df)} rows) from {bucket}/{object_path}")
            return df

        except Exception as e:
            print(f"❌ Error reading DataFrame: {e}")
            return None

    def list_objects(self, zone, prefix=''):
        """List objects in a zone"""
        try:
            bucket = self.zones[zone]
            objects = self.client.list_objects(bucket, prefix=prefix, recursive=True)

            object_list = []
            for obj in objects:
                object_list.append({
                    'name': obj.object_name,
                    'size': obj.size,
                    'last_modified': obj.last_modified.isoformat(),
                    'path': f"s3://{bucket}/{obj.object_name}"
                })

            return object_list

        except S3Error as e:
            print(f"❌ Error listing objects: {e}")
            return []

    def get_object_metadata(self, bucket, object_path):
        """Get metadata for an object"""
        try:
            stat = self.client.stat_object(bucket, object_path)
            return {
                'size': stat.size,
                'last_modified': stat.last_modified.isoformat(),
                'content_type': stat.content_type,
                'metadata': stat.metadata
            }
        except S3Error as e:
            print(f"❌ Error getting metadata: {e}")
            return None

    def upload_event_to_lake(self, event_data, event_type):
        """Upload event data to events zone"""
        try:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
            object_name = f"{event_type}/{timestamp}.json"

            event_json = json.dumps(event_data, indent=2)
            buffer = io.BytesIO(event_json.encode('utf-8'))

            self.client.put_object(
                'events',
                object_name,
                buffer,
                length=buffer.getbuffer().nbytes,
                content_type='application/json',
                metadata={'event_type': event_type}
            )

            return f"s3://events/{object_name}"

        except Exception as e:
            print(f"❌ Error uploading event: {e}")
            return None


def main():
    """Test Data Lake Manager"""
    lake = DataLakeManager()

    # Test upload
    print("\n📤 Testing uploads...")

    # Create test DataFrame
    test_data = pd.DataFrame({
        'id': [1, 2, 3],
        'name': ['Product A', 'Product B', 'Product C'],
        'price': [10.99, 20.99, 30.99]
    })

    path = lake.upload_dataframe_to_raw(test_data, 'test_data', format='parquet')
    print(f"Uploaded to: {path}")

    # Test list
    print("\n📋 Listing objects in raw zone...")
    objects = lake.list_objects('raw')
    for obj in objects[:5]:
        print(f"  - {obj['name']} ({obj['size']} bytes)")

    print("\n✓ Data Lake Manager test complete")


if __name__ == "__main__":
    main()