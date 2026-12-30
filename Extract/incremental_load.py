from full_load import extract_stock_data
from watermark import load_watermarks, save_watermark
from minio_storage import save_to_bronze


def incremental_load(symbol, data, watermark):

    new_records = []

    for record in data:

        record_date = record["date"]

        if record_date > watermark:
            new_records.append(record)

    return new_records
 