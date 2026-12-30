import json
import io
import os
from pathlib import Path
from minio import Minio
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")
access_key = os.getenv("MINIO_ROOT_USER")
secret_key = os.getenv("MINIO_ROOT_PASSWORD")

if not access_key or not secret_key:
    raise RuntimeError("MINIO_ACCESS_KEY and MINIO_SECRET_KEY must be set in .env or the environment")

client = Minio(
    "localhost:9000",
    access_key=access_key,
    secret_key=secret_key,
    secure=False,
)

BUCKET_NAME = "bronze"
def save_to_bronze(symbol, records):

    # Convert Python records into JSON bytes
    json_data = json.dumps(
        records,
        indent=4,
        default=str
    ).encode("utf-8")

    # Create an in-memory file
    json_buffer = io.BytesIO(json_data)

    # MinIO object path
    object_name = f"nepse/{symbol}/data.json"

    # Upload directly to MinIO
    client.put_object(
        bucket_name=BUCKET_NAME,
        object_name=object_name,
        data=json_buffer,
        length=len(json_data),
        content_type="application/json"
    )

    print(
        f"Uploaded {len(records)} records "
        f"to {BUCKET_NAME}/{object_name}"
    )
